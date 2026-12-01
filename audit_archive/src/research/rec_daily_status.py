#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/rec_daily_status.py — 04시 보고가 읽을 **시장별 추천 상태 1줄 요약** (제85차 트랙E 5항).

무엇을 만드나
  rec_market_link 가 남긴 회차 기록(cycle_market·scheduled_round·gate_eval·outbox·rec_event)과
  발송 게이트 설정을 읽어 시장(UP/KR/US)마다 **한 줄**을 만든다. 04시 보고는 `daily_report_generator.py`
  본체를 고치지 않고 이 모듈의 JSON(`one_lines`)만 읽어 붙이면 된다(트랙 A 충돌 방지).

세 가지 구분(지시 #16933 5항)
  · `분석 공백`        — 그 시장의 원장이 오래됐거나 읽히지 않아 후보 평가 자체가 안 된 상태(DATA_GAP).
  · `발송 비활성·실패` — 후보/자격은 있는데 발송이 꺼져 있거나(승인·게이트 잠금) 발송에 실패한 상태.
  · `보낼 종목 없음`   — 분석은 정상으로 돌았고 새 후보가 0건(또는 전부 준비 미달)인 상태.
  · (예외) `발송 N건`  — 실제로 내보낸 건이 있는 정상 상태.

경계: 읽기 전용. 파일 쓰기는 `research/.p85_track_e/rec_daily_status.json` 하나뿐이며 실발송 없음.

사용
  python3 research/rec_daily_status.py --write      # JSON 생성(04시 보고용)
  python3 research/rec_daily_status.py --print      # 사람이 읽는 3줄
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
try:                      # 87차 트랙C: 집계 스코프는 원장 모듈의 **단일 술어**를 쓴다.
    import rec_ledger as R
    SCOPE_WHERE_REALTIME = R.scope_where(R.SCOPE_REALTIME)
    SCOPE_WHERE_BACKFILL = R.scope_where(R.SCOPE_BACKFILL)
    SCOPE_NOTE = R.SCOPE_NOTE
    TIERS = R.TIERS
    _SCOPE_OK = True
    R_ref = R
except Exception:         # 원장 모듈이 없으면 같은 술어를 그대로 쓰는다(문자열 이중화 방지)
    R = None
    SCOPE_WHERE_REALTIME = "data_provenance='prospective_shadow'"
    SCOPE_WHERE_BACKFILL = "data_provenance<>'prospective_shadow'"
    SCOPE_NOTE = "실시간=prospective_shadow / 과거재생=그 밖"
    TIERS = ("실험 후보", "전진검증 중", "매수 검토 가능", "매수 부적합")
    _SCOPE_OK = False
    R_ref = None

ROOT = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
WORK = Path(os.environ.get("REC_WORK_DIR") or (ROOT / "research" / ".p85_track_e"))
DB_DEFAULT = Path(os.environ.get("REC_LIVE_DB") or (ROOT / "research" / ".p84_track_b" / "rec_live.db"))
GATE_PATH = Path(os.environ.get("REC_GATE_PATH")
                 or (ROOT / "research" / ".p84_track_b" / "rec_send_gate.json"))
APPROVED_PATH = Path(os.environ.get("REC_APPROVED_PATH")
                     or (ROOT / "research" / ".p84_track_b" / "rec_approved_versions.json"))
OUT_PATH = WORK / "rec_daily_status.json"
MARKETS = ("UP", "KR", "US")
MARKET_LABEL = {"UP": "업비트", "KR": "한국주식", "US": "미국주식"}


def iso(epoch):
    return datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%dT%H:%M:%S")


def load_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


def _latest_cycle(con, market):
    """시장의 전략별 마지막 회차 행(전략별 1개)."""
    out = {}
    for row in con.execute(
            "SELECT strategy,status,detail,n_source,n_new,n_recorded,n_gate_eligible,at FROM cycle_market "
            "WHERE market=? ORDER BY id DESC", (market,)):
        out.setdefault(row[0], dict(strategy=row[0], status=row[1], detail=row[2],
                                    n_source=row[3], n_new=row[4], n_recorded=row[5],
                                    n_eligible=row[6], at=row[7]))
    return list(out.values())


def _round_for(con, market):
    row = con.execute("SELECT at,trigger,send_mode,status,n_candidates,n_ready,n_eligible,n_sent,"
                      "markets_json,blocked_json FROM scheduled_round ORDER BY round_id DESC LIMIT 1").fetchone()
    if not row:
        return None
    per = {}
    try:
        allm = json.loads(row[8] or "{}") or {}
        per = {k: v for k, v in allm.items() if str(k).split("/")[0] == market}
    except Exception:
        per = {}
    agg = dict(n_new=0, n_ready=0, n_eligible=0, n_sent=0, n_prospective=0, n_backfill=0, details=[])
    rv = {}
    for k, v in per.items():
        rv.update({kk: vv for kk, vv in v.items() if kk not in ("blocked_reasons",)})
        agg["n_new"] += int(v.get("n_new") or 0)
        agg["n_ready"] += int(v.get("n_ready") or 0)
        agg["n_eligible"] += int(v.get("n_eligible") or 0)
        agg["n_sent"] += int(v.get("n_sent") or 0)
        agg["n_prospective"] += int(v.get("n_prospective") or 0)
        agg["n_backfill"] += int(v.get("n_backfill") or 0)
        if v.get("blocked_reasons"):
            for bk, bv in (v.get("blocked_reasons") or {}).items():
                agg.setdefault("blocked_reasons", {})
                agg["blocked_reasons"][bk] = agg["blocked_reasons"].get(bk, 0) + int(bv)
        agg["details"].append({k2: v.get(k2) for k2 in ("status", "n_new", "n_ready",
                                                        "n_eligible", "n_sent", "blocked_reasons")})
    rv.update(agg)
    return dict(at=row[0], trigger=row[1], send_mode=row[2], status=row[3],
                n_candidates=agg["n_new"], n_ready=agg["n_ready"], n_eligible=agg["n_eligible"],
                n_sent=agg["n_sent"], market=rv,
                blocked=(json.loads(row[9] or "{}") if row[9] else {}))


def build_status(*, db_path=DB_DEFAULT, now=None):
    now = int(now or datetime.now(KST).timestamp())
    gate = load_json(GATE_PATH, {}) or {}
    approved = (load_json(APPROVED_PATH, {}) or {}).get("approved") or []
    live_enabled = bool(gate.get("live_enabled"))
    markets = {}
    if not Path(db_path).exists():
        return dict(at=iso(now), db=str(db_path), error="db_missing", live_enabled=live_enabled,
                    approved_n=len(approved), markets={}, one_lines=[
                        "%s: 분석 공백 — 추천 원장 없음" % MARKET_LABEL[m] for m in MARKETS])
    con = sqlite3.connect("file:%s?mode=ro" % Path(db_path), uri=True, timeout=10)
    con.execute("PRAGMA query_only=ON")
    try:
        for mkt in MARKETS:
            cycles = _latest_cycle(con, mkt)
            rnd = _round_for(con, mkt)
            n_cand = int((rnd or {}).get("n_candidates") or 0)
            n_pros = int((rnd or {}).get("market", {}).get("n_prospective") or 0)
            n_back = int((rnd or {}).get("market", {}).get("n_backfill") or 0)
            n_ready = int((rnd or {}).get("n_ready") or 0)
            n_elig = int((rnd or {}).get("n_eligible") or 0)
            n_sent = int((rnd or {}).get("n_sent") or 0)
            # 87차: 회차 JSON 이 스코프를 구분해 기록하기 전(legacy)이면 n_new 가 전쳬(재생 포힘)이다.
            rnd_semantics = ("v87" if (rnd and (rnd.get("market") or {}).get("n_evaluated") is not None)
                             else "legacy")
            n_rt = n_pros if rnd else 0
            send_mode = (rnd or {}).get("send_mode") or "off"
            blocked = (rnd or {}).get("market", {}).get("blocked_reasons") or {}
            fresh = [c for c in cycles if c["status"] in ("SIGNALS", "NO_SIGNAL")]
            gaps = [c for c in cycles if c["status"] == "DATA_GAP"]
            # 87차: 24시간 추천 수는 **실시간/과거재생을 따로** 센다(과거재생을 새 추천처럼 세지 않는다).
            rec_today = con.execute(
                "SELECT COUNT(*) FROM recommendation WHERE market=? AND recommend_ts>=? AND "
                + SCOPE_WHERE_REALTIME, (mkt, now - 24 * 3600)).fetchone()[0]
            rec_today_bf = con.execute(
                "SELECT COUNT(*) FROM recommendation WHERE market=? AND recommend_ts>=? AND "
                + SCOPE_WHERE_BACKFILL, (mkt, now - 24 * 3600)).fetchone()[0]
            ev_today = con.execute(
                "SELECT COUNT(*) FROM rec_event e JOIN recommendation r ON r.rec_id=e.rec_id "
                "WHERE r.market=? AND r.recommend_ts>=? AND " + SCOPE_WHERE_REALTIME.replace(
                    "data_provenance", "r.data_provenance"), (mkt, now - 24 * 3600)).fetchone()[0]
            sent_all = con.execute(
                "SELECT COUNT(*) FROM outbox WHERE market=? AND state IN ('SERVER_ACCEPTED','CONFIRMED')",
                (mkt,)).fetchone()[0]
            send_active = bool(live_enabled and approved and send_mode == "live")
            if not cycles:
                cat, why = "분석 공백", "회차 기록 없음(예약 미실행 또는 첫 회차 전)"
            elif len(gaps) == len(cycles):
                cat, why = "분석 공백", " · ".join("%s: %s" % (g["strategy"], (g["detail"] or "")[:60])
                                                 for g in gaps[:2])
            elif n_sent > 0:
                cat, why = "발송 %d건" % n_sent, "서버 접수 %d건" % n_sent
            elif n_elig > 0 or (n_pros > 0 and n_ready > 0):
                if n_elig == 0:
                    cat = "발송 비활성·실패"
                    why = "실시간 후보 %d·준비 %d·자격 0 — 게이트 차단(%s)" % (
                        n_pros, n_ready, ",".join(list(blocked)[:3]) or "사유 기록 없음")
                elif not send_active:
                    cat = "발송 비활성·실패"
                    why = "자격 %d건이나 발송 비활성(live=%s·승인 %d건·mode=%s)" % (
                        n_elig, live_enabled, len(approved), send_mode)
                else:
                    cat = "발송 비활성·실패"
                    why = "자격 %d건 발송 실패(원장 확인 필요)" % n_elig
            else:
                cat = "보낼 종목 없음"
                why = "평가 %s건·실시간 후보 %d · 자격 0" % (sum(int(c["n_source"] or 0) for c in fresh),
                                                     n_rt)
                if n_back:
                    why += " · 과거재생 %d건(실시간 집계 제외·연구용)" % n_back
                if blocked:
                    why += " · 참고: 차단 사유 %s" % ",".join(list(blocked)[:3])
                if not send_active:
                    why += " (발송 비활성: live=%s·승인 %d건·mode=%s)" % (
                        live_enabled, len(approved), send_mode)
            tier_rt = {t: _count_tier(con, mkt, t, SCOPE_WHERE_REALTIME) for t in TIERS}
            tier_bf = {t: _count_tier(con, mkt, t, SCOPE_WHERE_BACKFILL) for t in TIERS}
            bf_ledger_total = sum(tier_bf.values())
            grades = _grades_block(con, mkt, tier_rt, tier_bf, live_enabled=live_enabled,
                                   approved_n=len(approved), send_mode=send_mode,
                                   market_enabled=bool(((gate.get("markets") or {}).get(mkt) or {}).get("enabled")),
                                   n_eligible=n_elig, blocked=blocked, n_pros=n_pros, n_ready=n_ready)
            markets[mkt] = dict(
                label=MARKET_LABEL[mkt], category=cat, reason=why, strategies=cycles,
                round=rnd, round_semantics=rnd_semantics,
                n_candidates=n_rt, n_candidates_scope="realtime",
                n_candidates_legacy=n_cand if rnd_semantics == "legacy" else None,
                n_backfill=n_back, n_backfill_round=n_back, n_backfill_ledger=bf_ledger_total,
                n_prospective=n_pros,
                n_ready=n_ready, n_eligible=n_elig, n_sent=n_sent,
                send_mode=send_mode, send_active=send_active, blocked=blocked,
                recommendations_24h=rec_today, recommendations_24h_backfill=rec_today_bf,
                recommendation_events_24h=ev_today,
                tier_counts=dict(realtime=tier_rt, backfill=tier_bf,
                                 review_realtime=tier_rt.get("매수 검토 가능", 0),
                                 review_backfill=tier_bf.get("매수 검토 가능", 0)),
                grades=grades,
                mock_trades=_mock_trade_block(con, mkt),
                sent_total=sent_all)
        jdg = (_judgment_block(con) if _SCOPE_OK
               else dict(error="rec_ledger 미로드 — 판단 기록 현황 생략"))
        corr = _corrections_block(con)
        signal_dates = _signal_date_block(con)
        # ── 지시 #21914 4항: 단계별([급등 전조]/[급등 진행 중]/[매수 검토]/사후감지/Shadow) 집계
        try:
            import rec_surge_alert as SA
            surge = SA.summarize(con, lo_ep=now - 24 * 3600, hi_ep=now + 1)
        except Exception as exc:                  # noqa: BLE001 — 집계 실패가 1줄 요약을 깨지 않는다
            surge = dict(error="%s:%s" % (type(exc).__name__, exc))
    finally:
        con.close()
    lines = []
    backfill_lines = []
    for mkt in MARKETS:
        m = markets[mkt]
        lines.append("%s: %s — %s" % (MARKET_LABEL[mkt], m["category"], m["reason"]))
        tc = m["tier_counts"]
        backfill_lines.append(
            "%s: 과거재생 원장 %d건(이번 회차 재생 %d건) — 등급(매수 검토 가능 %d·전진검증 중 %d·실험 후보 %d·매수 부적합 %d) · 실시간 집계 제외 · 발송 자격 0"
            % (MARKET_LABEL[mkt], m["n_backfill_ledger"], m["n_backfill_round"],
               tc["backfill"].get("매수 검토 가능", 0),
               tc["backfill"].get("전진검증 중", 0), tc["backfill"].get("실험 후보", 0),
               tc["backfill"].get("매수 부적합", 0)))
    scope = dict(
        realtime_where=SCOPE_WHERE_REALTIME, backfill_where=SCOPE_WHERE_BACKFILL,
        review_realtime={m: markets[m]["tier_counts"]["review_realtime"] for m in MARKETS},
        review_backfill={m: markets[m]["tier_counts"]["review_backfill"] for m in MARKETS},
        note=SCOPE_NOTE)
    jdg = locals().get("jdg") or dict(error="판단 블록 없음")
    surge = locals().get("surge") or dict(error="급등 알림 집계 없음")
    surge_lines = (surge.get("totals") or {}).get("lines") or [
        "%s: %s" % (MARKET_LABEL[m], "급등 알림 집계 불가(%s)" % (surge.get("error") or "첫 회차 전"))
        for m in MARKETS]
    surge_headline = (surge.get("totals") or {}).get("headline") or "급등 알림 집계 없음"
    five_lines = []
    for mkt in MARKETS:
        g = markets[mkt]["grades"]
        five_lines.append(
            "%s — [과거 재생 등급] n=%d %s (실시간 자격 아님) | [실시간 연구 등급] n=%d %s | "
            "[발송 자격] %d건%s | [발송 잠금] %s | [텔레그램 수락] %d건"
            % (MARKET_LABEL[mkt], g["backfill"]["n"], _tier_text(g["backfill"]["tiers"]),
               g["realtime_research"]["n"], _tier_text(g["realtime_research"]["tiers"]),
               g["dispatch_eligibility"]["n"],
               (" (" + g["dispatch_eligibility"]["reason"] + ")") if g["dispatch_eligibility"]["n"] == 0 else "",
               g["dispatch_lock"]["short"], g["telegram_acceptance"]["accepted"]))
    five_axes = dict(
        labels=dict(backfill="과거 재생 등급(연구 재생·실시간 자격 아님)",
                    realtime_research="실시간 연구 등급(전략 단위)",
                    dispatch_eligibility="발송 자격(후보 단위 11조건)",
                    dispatch_lock="발송 잠금(3중)",
                    telegram_acceptance="텔레그램 수락(서버 접수)"),
        markets={m: markets[m]["grades"] for m in MARKETS},
        totals=dict(
            backfill_n=sum(markets[m]["grades"]["backfill"]["n"] for m in MARKETS),
            realtime_research_n=sum(markets[m]["grades"]["realtime_research"]["n"] for m in MARKETS),
            dispatch_eligible=sum(markets[m]["grades"]["dispatch_eligibility"]["n"] for m in MARKETS),
            dispatch_locked=all(markets[m]["grades"]["dispatch_lock"]["locked"] for m in MARKETS),
            telegram_accepted=sum(markets[m]["grades"]["telegram_acceptance"]["accepted"] for m in MARKETS)),
        lines=five_lines,
        note=("다섯 축은 서로 다른 것이다. 과거 재생 등급·실시간 연구 등급은 **전략 등급**이고, "
              "발송 자격은 **후보 단위 11조건**, 발송 잠금은 **전역 3중 잠금**, 텔레그램 수락은 "
              "**서버 접수 기록**이다. 하나를 다른 것으로 읽지 않는다."))
    return dict(at=iso(now), db=str(db_path), live_enabled=live_enabled, approved_n=len(approved),
                gate_markets={k: bool((v or {}).get("enabled"))
                              for k, v in (gate.get("markets") or {}).items()},
                markets=markets, one_lines=lines, backfill_lines=backfill_lines, scope=scope,
                judgment=jdg, five_axes=five_axes, five_lines=five_lines,
                surge_alerts=surge, surge_lines=surge_lines, surge_headline=surge_headline,
                corrections=locals().get("corr") or {},
                signal_dates=locals().get("signal_dates") or {},
                mock_trades={m: markets[m]["mock_trades"] for m in MARKETS},
                note=("시장별 1줄 요약 — 04시 보고는 이 'one_lines'를 그대로 읽는다. "
                      "보낼 종목 없음 / 분석 공백 / 발송 비활성·실패 구분. "
                      "실시간 후보는 data_provenance='prospective_shadow' 만이며 과거재생은 backfill_lines로 분리한다. "
                      "등급·자격·잠금·수락은 five_axes 에서 각각 따로 읽는다. "
                      "급등 3단계 알림(#21914)은 surge_lines·surge_alerts 에서 단계별로 읽는다."))


def _tier_text(tiers):
    return " · ".join("%s %d" % (t, int((tiers or {}).get(t, 0))) for t in TIERS)


def _grades_block(con, market, tier_rt, tier_bf, *, live_enabled, approved_n, send_mode,
                  market_enabled, n_eligible, blocked, n_pros, n_ready):
    """88차 6항: 과거 재생 등급 / 실시간 연구 등급 / 발송 자격 / 발송 잠금 / 텔레그램 수락."""
    try:
        acc = int(con.execute(
            "SELECT COUNT(*) FROM outbox WHERE market=? AND state IN ('SERVER_ACCEPTED','CONFIRMED')",
            (market,)).fetchone()[0])
        conf = int(con.execute(
            "SELECT COUNT(*) FROM outbox WHERE market=? AND state='CONFIRMED'", (market,)).fetchone()[0])
        mids = int(con.execute(
            "SELECT COUNT(*) FROM delivery_attempt WHERE ok=1 AND message_id IS NOT NULL"
            " AND rec_id IN (SELECT rec_id FROM recommendation WHERE market=?)", (market,)).fetchone()[0])
    except Exception:
        acc = conf = mids = 0
    lock_reasons = []
    if not live_enabled:
        lock_reasons.append("live_enabled=false")
    if approved_n == 0:
        lock_reasons.append("승인 0건")
    if not market_enabled:
        lock_reasons.append("시장 닫힘")
    if send_mode != "live":
        lock_reasons.append("mode=%s" % send_mode)
    locked = bool(lock_reasons)
    fail_top = sorted((blocked or {}).items(), key=lambda kv: -int(kv[1] or 0))[:4] if blocked else []
    return dict(
        backfill=dict(label="과거 재생 등급(연구 재생)", tiers=dict(tier_bf), n=sum(tier_bf.values()),
                      dispatch_eligible=0,
                      note="data_provenance<>'prospective_shadow' — 실시간 후보·자격·발송 경로를 타지 않는다"),
        realtime_research=dict(label="실시간 연구 등급(전략 단위)", tiers=dict(tier_rt),
                               n=sum(tier_rt.values()), review=int(tier_rt.get("매수 검토 가능", 0)),
                               note="전략 등급이다. '매수 검토 가능'이어도 발송 자격과 같지 않다"),
        dispatch_eligibility=dict(label="발송 자격", n=int(n_eligible),
                                  reason=("자격 0 — 후보 %d·준비 %d·게이트 차단(%s)"
                                          % (n_pros, n_ready, ",".join(k for k, _ in fail_top) or "기록 없음")
                                          if not n_eligible else "자격 %d건" % n_eligible),
                                  failing=[k for k, _ in fail_top]),
        dispatch_lock=dict(label="발송 잠금", locked=locked,
                           live_enabled=bool(live_enabled), approved_n=int(approved_n),
                           market_enabled=bool(market_enabled), send_mode=send_mode,
                           reasons=lock_reasons,
                           short=(("잠김(" + "·".join(lock_reasons) + ")") if locked else "열림")),
        telegram_acceptance=dict(label="텔레그램 수락", accepted=acc, confirmed=conf,
                                 message_ids=mids, visible=bool(acc or conf),
                                 note="서버 접수(outbox)·확인(CONFIRMED)·message_id 기록 수"),
    )


def _mock_trade_block(con, market):
    """개별 모의매매 내부 원장 요약 — 30분 보고 없이 04시 보고에만 쓴다."""
    out = dict(n=0, wins=0, losses=0, mean_realized_pct=None, realtime=0, backfill=0,
               judged_fillable=0, sent_fillable=0, note=(
                   "개별 모의매매는 내부 원장(outcome·dual_time_eval)에만 기록한다. "
                   "30분 정기 보고는 중단 상태이며 이 요약은 04시 보고가 읽는다."))
    try:
        r = con.execute(
            "SELECT COUNT(*), SUM(o.win=1), SUM(o.win=0), ROUND(AVG(o.realized_pct),4)"
            " FROM outcome o JOIN recommendation r ON r.rec_id=o.rec_id WHERE r.market=?",
            (market,)).fetchone()
        out.update(n=int(r[0] or 0), wins=int(r[1] or 0), losses=int(r[2] or 0),
                   mean_realized_pct=r[3])
        out["realtime"] = int(con.execute(
            "SELECT COUNT(*) FROM outcome o JOIN recommendation r ON r.rec_id=o.rec_id"
            " WHERE r.market=? AND " + SCOPE_WHERE_REALTIME.replace("data_provenance", "r.data_provenance"),
            (market,)).fetchone()[0])
        out["backfill"] = out["n"] - out["realtime"]
        d = con.execute(
            "SELECT SUM(d.judged_fillable), SUM(d.sent_fillable),"
            " SUM(CASE WHEN d.provenance='realtime' THEN 1 ELSE 0 END),"
            " SUM(CASE WHEN d.provenance<>'realtime' OR d.provenance IS NULL THEN 1 ELSE 0 END)"
            " FROM dual_time_eval d JOIN recommendation r ON r.rec_id=d.rec_id WHERE r.market=?",
            (market,)).fetchone()
        out["judged_fillable"] = int(d[0] or 0)
        out["sent_fillable"] = int(d[1] or 0)
        out["dual_time_n"] = int((d[2] or 0) + (d[3] or 0))
        out["dual_time_realtime"] = int(d[2] or 0)
        out["dual_time_backfill"] = int(d[3] or 0)
    except Exception as exc:
        out["error"] = "%s:%s" % (type(exc).__name__, exc)
    return out


def _corrections_block(con):
    """88차 4항: 정정 대장(append-only) 현황 — 원본 행은 그대로다."""
    out = dict(total=0, by_scope={}, by_method={}, note=(
        "정정은 원본 행을 덮어쓰지 않고 correction_record 에만 남긴다."))
    try:
        for scope, method, n in con.execute(
                "SELECT scope, method, COUNT(*) FROM correction_record GROUP BY 1,2"):
            out["total"] += int(n)
            out["by_scope"][scope] = out["by_scope"].get(scope, 0) + int(n)
            out["by_method"][method] = out["by_method"].get(method, 0) + int(n)
    except Exception as exc:
        out["error"] = "%s:%s" % (type(exc).__name__, exc)
    return out


def _signal_date_block(con):
    """신호일(정정 포함)별 건수 — 재생/실시간 분리. 보고가 recommend(재생) 날짜로 오독하지 않게 한다."""
    out = {}
    try:
        for mkt, prov, d, n in con.execute(
                "SELECT market, CASE WHEN data_provenance='prospective_shadow' THEN 'realtime' ELSE 'backfill' END,"
                " date(signal_ts,'unixepoch','+9 hours') d, COUNT(*)"
                " FROM recommendation GROUP BY 1,2,3 ORDER BY 1,2,3"):
            out.setdefault(mkt, {}).setdefault(prov, {})[d] = int(n)
    except Exception as exc:
        out["error"] = "%s:%s" % (type(exc).__name__, exc)
    out["note"] = ("recommend_ts 는 재생(백필) 시각이고 signal_ts 는 신호일이다. 보고는 signal_ts 기준으로 한다.")
    return out


def _count_tier(con, market, tier, scope_where):
    return int(con.execute(
        "SELECT COUNT(*) FROM recommendation WHERE market=? AND tier=? AND " + scope_where,
        (market, tier)).fetchone()[0])


def _judgment_block(con):
    """판단 시점 3요소(확률·예측 기간·전략 버전) 기록 현황 + Shadow 채점 대기."""
    try:
        out = dict(realtime=R.judgment_summary(con, R.SCOPE_REALTIME),
                   backfill=R.judgment_summary(con, R.SCOPE_BACKFILL))
    except sqlite3.Error as exc:            # 구버전 원장(judgment_record 없음)에서도 04시 요약이 살아남는다
        return dict(error="%s:%s" % (type(exc).__name__, exc),
                    note="judgment_record 표가 없는 원장이다(88차 이전). 원장을 새로 만들면 채워진다.")
    try:
        out["shadow_handoff"] = {r[0]: int(r[1]) for r in con.execute(
            "SELECT state,COUNT(*) FROM shadow_handoff GROUP BY state")}
        out["shadow_scored_by_horizon"] = [
            dict(horizon_sec=int(r[0]), scope=r[1], n=int(r[2]), hit_target=int(r[3] or 0),
                 hit_stop=int(r[4] or 0))
            for r in con.execute(
                "SELECT horizon_sec,scope,COUNT(*),SUM(hit_target),SUM(hit_stop) FROM shadow_handoff "
                "WHERE state='SCORED' GROUP BY 1,2 ORDER BY 1,2")]
    except Exception as exc:
        out["shadow_handoff"] = None
        out["handoff_error"] = "%s:%s" % (type(exc).__name__, exc)
    out["note"] = ("model_prob·eta 는 실제 모델 출력이 없으면 미측정(NULL) — 상수(3600/86400)는 "
                   "horizon_sec(예측 기간)로만 기록한다. 미측정분은 shadow_handoff 로 넘겨 사후 채점한다.")
    return out


def write_status(*, db_path=DB_DEFAULT, now=None, out=None):
    st = build_status(db_path=db_path, now=now)
    path = Path(out or OUT_PATH)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(st, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(path)
    st["path"] = str(path)
    md = Path(str(path).replace(".json", ".md"))
    body = ["- " + ln for ln in st.get("one_lines") or []]
    if st.get("surge_lines"):
        body += ["", "### 급등 3단계 알림 집계(#21914)", "- " + str(st.get("surge_headline") or "-")]
        body += ["- " + ln for ln in st["surge_lines"]]
    if st.get("five_lines"):
        body += ["", "### 다섯 축 분리"] + ["- " + ln for ln in st["five_lines"]]
    if st.get("backfill_lines"):
        body += ["", "### 과거 재생"] + ["- " + ln for ln in st["backfill_lines"]]
    md.write_text("\n".join(body) + "\n", encoding="utf-8")
    st["md_path"] = str(md)
    return st


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--print", dest="do_print", action="store_true")
    ap.add_argument("--db", default=str(DB_DEFAULT))
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    st = write_status(db_path=a.db, out=a.out) if a.write else build_status(db_path=a.db)
    if a.do_print or not a.write:
        for line in st.get("one_lines") or []:
            print(line)
        if st.get("error"):
            print("error:", st["error"], file=sys.stderr)
    if a.write:
        print(json.dumps({"path": st["path"], "one_lines": st["one_lines"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
