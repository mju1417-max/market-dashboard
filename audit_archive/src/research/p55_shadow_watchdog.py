#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
p55_shadow_watchdog.py — P1·P2 독립 Shadow 무과금 오류·실행누락 감시(신뢰성 7항 + 제55차 코드감사 P0 후속)

목적
  · 정상 무신호 tick 은 AI 호출 0원(quiet)로 끝나야 한다(비용 절감).
  · 그러나 (a) 연속 오류, (b) 실행 누락(직전 tick 과 간격 초과), (c) **이번 실행이 자기 tick_id 를
    실제로 남기지 못한 경우**, (d) **감시기 자체가 판정에 실패한 경우** 는 조용히 지나가면 안 된다.
  · 그래서 check.sh 가 tick 직후 이 감시를 **stdlib 만으로** 한 번 돌리고, 경보일 때만 exit 2 로
    열어 예약 시스템이 복구 turn 을 열게 한다(exit 2 = 관측 실패 = repair turn).

제55차 코드감사 P0 수정(2026-11-22)
  · 이전 판은 "직전 tick 이 최근에 있으면" 이번 실행이 tick 을 남기지 못해도 정상으로 봤다.
    이제 check.sh 가 runner 가 돌려준 tick_id 를 --expect-tick-id 로 넘기고, 이 감시기는
    (1) state/ticks.jsonl, (2) state/last_tick.json, (3) DB ticks 테이블(읽기 전용) 세 곳에서
    **그 tick_id 가 실제로 저장됐는지** 확인한다. 없으면 이전 tick 의 최근성과 무관하게 경보한다.
  · runner rc≠0 이면 언제나 경보한다(부분 실패를 조용히 넘기지 않는다).
  · 감시기 자체 예외(파일 파손·DB 잠금 등)는 verdict=alert(reason=watchdog_error) + exit 2 로 전파한다.

판정(기본값)
  ok    : exit 0  — 정상. check.sh 는 이어서 exit 1(quiet)로 끝난다.
  alert : exit 2  — 다음 중 하나 이상
          · consecutive_errors : 연속 오류 tick 이 --max-consecutive-errors(기본 3) 이상
          · missed_run         : 직전 tick 과의 간격이 --max-gap-min(기본 12분) 초과
          · tick_missing       : 이번 실행이 ticks.jsonl 에 새 줄을 남기지 못함(runner rc≠0·timeout·크래시)
          · tick_not_persisted : --expect-tick-id 가 state·DB 어디에도 없음(=이번 실행 미기록)
          · runner_failed      : runner 종료코드가 0 이 아님
          · tick_aged          : 마지막 tick 기록이 --max-tick-age-min(기본 12분)보다 오래됨(재개 직후 포함)
          · watchdog_error     : 감시기 자체 예외(판정 불가). 판정 불가는 통과가 아니다.

읽기만 한다(state/ 안의 ticks.jsonl·last_tick.json + --db 가 주어지면 ticks 테이블 SELECT). 쓰기 0.
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
from pathlib import Path

KST_OFF = 9 * 3600


def parse_iso(s):
    try:
        import datetime as dt
        return int(dt.datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S")
                   .replace(tzinfo=dt.timezone(dt.timedelta(hours=9))).timestamp())
    except Exception:  # noqa: BLE001
        return None


def load_jsonl(path, tail=40):
    try:
        lines = Path(path).read_text(encoding="utf-8", errors="replace").splitlines()
    except Exception:  # noqa: BLE001
        return []
    out = []
    for ln in lines[-tail:]:
        try:
            out.append(json.loads(ln))
        except Exception:  # noqa: BLE001
            continue
    return out


def _db_tick(db_path, tick_id):
    """DB(읽기 전용)에 이번 tick 이 저장됐는지 확인한다. 실패는 예외로 드러낸다(조용한 통과 금지)."""
    con = sqlite3.connect("file:%s?mode=ro" % Path(db_path).resolve(), uri=True, timeout=10)
    try:
        con.execute("pragma query_only=1")
        row = con.execute("select run_at from ticks where tick_id=?", (tick_id,)).fetchone()
        return (row[0] if row else None)
    finally:
        con.close()


def judge(state_dir, runner_rc=0, max_gap_min=12.0, max_consecutive_errors=3,
          max_tick_age_min=12.0, now=None, expect_tick_id=None, since_ts=None, db_path=None):
    state = Path(state_dir)
    now = float(now if now is not None else time.time())
    ticks = load_jsonl(state / "ticks.jsonl", tail=40)
    last_tick = {}
    try:
        last_tick = json.loads((state / "last_tick.json").read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        last_tick = {}

    reasons, ev = [], {}
    errs, gap_min, age_min = [], None, None
    # 연속 오류(끝에서부터)
    for t in reversed(ticks):
        bad = bool(t.get("errors")) or str(t.get("outcome") or "") == "error"
        if not bad:
            break
        errs.append(t)
    ev["consecutive_errors"] = len(errs)
    ev["last_error"] = (errs[0].get("errors") or [None])[0] if errs else None
    if len(errs) >= max_consecutive_errors:
        reasons.append("consecutive_errors")

    if len(ticks) >= 2:
        a, b = parse_iso(ticks[-2].get("run_at")), parse_iso(ticks[-1].get("run_at"))
        if a and b:
            gap_min = round((b - a) / 60.0, 2)
    ev["gap_min"] = gap_min
    if gap_min is not None and gap_min > max_gap_min:
        reasons.append("missed_run")

    last_at = parse_iso((ticks[-1] or {}).get("run_at")) if ticks else None
    if last_at is None:
        last_at = parse_iso(last_tick.get("run_at"))
    if last_at is None:
        # 기록이 아예 없음 → 첫 실행 실패로 본다(정상 가동 중이면 반드시 생긴다)
        reasons.append("tick_missing")
    else:
        age_min = round((now - last_at) / 60.0, 2)
        ev["last_tick_age_min"] = age_min
        if age_min > max_tick_age_min:
            reasons.append("tick_aged")

    # ── P0: 이번 실행의 tick_id 가 실제로 저장됐는지(이전 tick 의 최근성은 근거가 아니다) ──
    if expect_tick_id:
        in_state = any(str(t.get("tick_id")) == str(expect_tick_id) for t in ticks)
        in_last = str(last_tick.get("tick_id")) == str(expect_tick_id)
        in_db = None
        if db_path:
            in_db = _db_tick(db_path, expect_tick_id) is not None
        ev["expect_tick_id"] = expect_tick_id
        ev["tick_in_state_jsonl"] = in_state
        ev["tick_in_last_tick"] = in_last
        ev["tick_in_db"] = in_db
        if not (in_state or in_last or bool(in_db)):
            reasons.append("tick_missing")
            reasons.append("tick_not_persisted")
    if runner_rc not in (0, None):
        # runner 가 실패했는데 "그럴듯한 직전 tick" 이 있다는 이유로 통과시키지 않는다
        reasons.append("runner_failed")
    ev["runner_rc"] = runner_rc
    ev["since_ts"] = since_ts
    ev["ticks_seen"] = len(ticks)
    ev["last_tick"] = dict(tick_id=(ticks[-1] if ticks else {}).get("tick_id"),
                           run_at=(ticks[-1] if ticks else {}).get("run_at"),
                           blockers=(ticks[-1] if ticks else {}).get("blockers"),
                           signals=(ticks[-1] if ticks else {}).get("signals"))
    verdict = "alert" if reasons else "ok"
    return dict(verdict=verdict, reasons=sorted(set(reasons)), evidence=ev,
                thresholds=dict(max_gap_min=max_gap_min, max_consecutive_errors=max_consecutive_errors,
                                max_tick_age_min=max_tick_age_min), checked_at=time.strftime("%Y-%m-%dT%H:%M:%S"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", required=True)
    ap.add_argument("--runner-rc", type=int, default=0)
    ap.add_argument("--max-gap-min", type=float, default=12.0)
    ap.add_argument("--max-consecutive-errors", type=int, default=3)
    ap.add_argument("--max-tick-age-min", type=float, default=12.0)
    ap.add_argument("--now", type=float, default=None)
    ap.add_argument("--expect-tick-id", default=None, help="이번 실행이 남겼어야 하는 tick_id")
    ap.add_argument("--since-ts", type=float, default=None, help="이번 실행 시작 에포크(참고 기록)")
    ap.add_argument("--db", default=None, help="ticks 테이블을 읽기 전용으로 확인할 실측 원장 경로")
    a = ap.parse_args()
    try:
        out = judge(a.state_dir, a.runner_rc, a.max_gap_min, a.max_consecutive_errors, a.max_tick_age_min,
                    a.now, a.expect_tick_id, a.since_ts, a.db)
    except Exception as e:  # noqa: BLE001  — 감시기 자체 오류는 통과가 아니라 경보다
        out = dict(verdict="alert", reasons=["watchdog_error"],
                   evidence=dict(error=type(e).__name__ + ":" + str(e)[:200],
                                 expect_tick_id=a.expect_tick_id, db=a.db),
                   thresholds=dict(max_gap_min=a.max_gap_min,
                                   max_consecutive_errors=a.max_consecutive_errors,
                                   max_tick_age_min=a.max_tick_age_min),
                   checked_at=time.strftime("%Y-%m-%dT%H:%M:%S"))
        print(json.dumps(out, ensure_ascii=False, default=str))
        print("watchdog_error: " + type(e).__name__ + ":" + str(e)[:200], file=sys.stderr)
        return 2
    print(json.dumps(out, ensure_ascii=False, default=str))
    return 0 if out["verdict"] == "ok" else 2


if __name__ == "__main__":
    sys.exit(main())
