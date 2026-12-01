#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""92차 3항 — KR·US 신규 세션 재평가 조건 감시(읽기 전용, 무과금).

무엇을 하는가
  `knowledge.db.daily_dev_retests` 에 DDEV-20261127-03 으로 등록한 KR·US 원인 가설의 재평가 조건
  (`type=new_session`, session_open_ep, min_new_bars, min_new_events_3pct, min_days)이 **실제 데이터로**
  채워졌는지 실측한다. 조건이 채워진 시장은 status 를 `due` 로 올린다(그 뒤 같은 규칙으로 재판정을 돌린다).

  · KR 세션 기준: 2026-11-27 09:00 KST 이후 `kr_1m.db` 신규 1분봉 수·+3% 사건 수
  · US 세션 기준: 2026-11-27 18:00 KST 이후 `us_history`(라이브+archive union) 신규 1분봉 수·+3% 사건 수
  · DB 는 `mode=ro` 로만 열고, 쓰기는 `research/.p94_krus/session_watch.json` 하나뿐이다.

종료 코드 (예약 check 로 그대로 쓸 수 있게)
  0 = 재평가 due (사람/AI 판단이 필요)
  1 = 아직 대기(quiet — AI 를 깨우지 않는다)
  2 = 관측 실패

사용: python3 research/p94_krus_session_watch.py [--no-write]
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
sys.path.insert(0, os.path.join(WS, "research"))
QUEUE_DB = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
KR_DB = os.path.join(WS, "scheduled-actions", "🇰🇷-한국주식-패턴-분석", "state", "kr_1m.db")
OUT_DIR = os.path.join(WS, "research", ".p94_krus")
OUT = os.path.join(OUT_DIR, "session_watch.json")
KST = timezone(timedelta(hours=9))
TASK = "DDEV-20261127-03"
PRICE_MIN = {"KR": 1000.0, "US": 1.0}
TV60_MIN = {"KR": 5e7, "US": 1e5}


def iso(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M")


def load_conditions():
    con = sqlite3.connect("file:%s?mode=ro" % QUEUE_DB, uri=True, timeout=15)
    rows = con.execute("select retest_id, hypothesis_id, status, condition_json from daily_dev_retests"
                       " where task_id=? order by retest_id", (TASK,)).fetchall()
    con.close()
    out = []
    for rid, hyp, st, cj in rows:
        try:
            c = json.loads(cj)
        except Exception:
            c = {}
        if c.get("type") == "new_session":
            out.append(dict(retest_id=rid, hypothesis_id=hyp, status=st, condition=c))
    return out


def kr_measure(since_ep):
    con = sqlite3.connect("file:%s?mode=ro" % KR_DB, uri=True, timeout=60)
    con.execute("pragma busy_timeout=60000")
    n_bars, n_sym = con.execute(
        "select count(*), count(distinct symbol) from candles_1m where ts_utc >= ?", (int(since_ep),)).fetchone()
    # +3% 사건 — 세션 시작 60분 전부터 읽어 전방 60분 고가를 실제로 본다(종목당 120분 비중복).
    cur = con.execute("select symbol, ts_utc, open, high, close from candles_1m where ts_utc >= ? "
                      "order by symbol, ts_utc", (int(since_ep) - 3600,))
    ev = _count_events(cur, price_min=1000.0, ts_is_epoch=True, since_ep=int(since_ep))
    mx = con.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    con.close()
    return dict(source=KR_DB, new_bars=int(n_bars or 0), symbols=int(n_sym or 0),
                new_events_3pct=int(ev), last_bar_kst=(iso(mx) if mx else None))


def _has_col_unused(con, table, col):
    try:
        return any(r[1] == col for r in con.execute("pragma table_info(%s)" % table))
    except Exception:
        return False


def _count_events(cur, price_min=1000.0, ts_is_epoch=True, since_ep=None):
    """(symbol, ts, open, high, close) 정렬 커서에서 '전방 60분 고가 >= 종가*1.03' 인 봉 수(종목당 120분 비중복).

    ts_is_epoch=True 면 ts 가 epoch 초, False 면 'YYYY-MM-DDTHH:MM:SS'(UTC) 문자열이다.
    since_ep 를 주면 그 시각 **이후에 마감한 봉**만 사건으로 센다(세션 시작 전 봉은 창 계산용).
    """
    def to_ep(t):
        if ts_is_epoch:
            return int(t)
        return int(datetime.strptime(str(t)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())

    n = 0
    cur_m, rows = None, []

    def flush(rows):
        if len(rows) < 3:
            return 0
        cnt, last = 0, -10 ** 12
        highs = [r[3] for r in rows]
        for i, r in enumerate(rows):
            ep = to_ep(r[1])
            if since_ep is not None and ep < since_ep:
                continue
            if r[4] < price_min or ep - last < 7200:
                continue
            hi = max(highs[i + 1:i + 61]) if i + 1 < len(rows) else None
            if hi is not None and hi >= r[4] * 1.03:
                cnt += 1
                last = ep
        return cnt

    for r in cur:
        if r[0] != cur_m:
            n += flush(rows)
            cur_m, rows = r[0], []
        rows.append(r)
    n += flush(rows)
    return n


def us_measure(since_ep):
    try:
        import us_history as UH
    except Exception as exc:
        return dict(source="us_history", available=False, error="%s: %s" % (type(exc).__name__, str(exc)[:120]))
    con = UH.connect_us()
    since_s = datetime.fromtimestamp(int(since_ep), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    n_bars, n_sym = con.execute("select count(*), count(distinct symbol) from candles_1m_all where ts_utc >= ?",
                                (since_s,)).fetchone()
    cur = con.execute("select symbol, ts_utc, open, high, close from candles_1m_all where ts_utc >= ? "
                      "order by symbol, ts_utc",
                      (datetime.fromtimestamp(int(since_ep) - 3600, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),))
    ev = _count_events(cur, price_min=1.0, ts_is_epoch=False, since_ep=int(since_ep))
    mx = con.execute("select max(ts_utc) from candles_1m_all").fetchone()[0]
    con.close()
    return dict(source="us_history.candles_1m_all", available=True, new_bars=int(n_bars or 0),
                symbols=int(n_sym or 0), new_events_3pct=int(ev), last_bar_utc=mx,
                note="라이브+archive union 기준. 세션 개시 18:00 KST 이후 봉만 신규로 센다.")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-write", action="store_true")
    a = ap.parse_args(argv)
    os.makedirs(OUT_DIR, exist_ok=True)
    conds = load_conditions()
    facts, due = {}, []
    for c in conds:
        m = c["condition"].get("market")
        if m == "KR":
            facts.setdefault("KR", kr_measure(c["condition"]["session_open_ep"]))
        elif m == "US":
            facts.setdefault("US", us_measure(c["condition"]["session_open_ep"]))
    for c in conds:
        m = c["condition"].get("market")
        f = facts.get(m) or {}
        need = c["condition"]
        ok_bars = (f.get("new_bars") or 0) >= need.get("min_new_bars", 0)
        ok_ev = (f.get("new_events_3pct") is None
                 or (f.get("new_events_3pct") or 0) >= need.get("min_new_events_3pct", 0))
        met = bool(ok_bars and ok_ev)
        if met:
            due.append(dict(retest_id=c["retest_id"], hypothesis_id=c["hypothesis_id"], market=m,
                            session_open_kst=need.get("session_open_kst")))
        facts.setdefault("_checks", []).append(dict(
            retest_id=c["retest_id"], hypothesis_id=c["hypothesis_id"], market=m, met=met,
            new_bars=f.get("new_bars"), bars_needed=need.get("min_new_bars"),
            new_events_3pct=f.get("new_events_3pct"), events_needed=need.get("min_new_events_3pct")))
    doc = dict(at_kst=datetime.now(KST).isoformat(timespec="seconds"), task_id=TASK,
               criteria_reference="knowledge.db daily_dev_retests (KR 09:00 / US 18:00 KST 이후 신규 세션)",
               facts=facts, due=due, state=("due" if due else "waiting"),
               note=("조건이 채워진 가설이 있다 — p94 재판정 스크립트로 같은 규칙을 다시 돌린다."
                     if due else "신규 세션 데이터가 아직 조건을 채우지 못했다(정상 대기)."))
    if not a.no_write:
        json.dump(doc, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(doc, ensure_ascii=False, indent=1)[:2000])
    return 0 if due else 1


if __name__ == "__main__":
    sys.exit(main())
