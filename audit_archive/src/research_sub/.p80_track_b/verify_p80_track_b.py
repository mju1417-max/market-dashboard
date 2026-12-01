#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제80차 트랙B 독립 검증 — 분 중간 만기 경계 / 재시도·만료 알림 / 원장 연속성.

검증 대상은 **실제 등록된 예약 액션의 러너 파일**(scheduled-actions/🔬-p78-shadow-전진/runner/
p79_shadow.py)이다. 테스트는 research/.p80_track_b/ 안의 임시 원장·임시 state 에서만 쓰고,
운영 state/와 시장 1분봉 DB는 읽기 전용(mode=ro)으로만 만진다. 텔레그램은 stub(sender 인자)로
대체하여 실제 사용자 텔레그램으로 아무것도 보내지 않는다.

산출: research/test_results/verify_p80_track_b_20261123.json
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import traceback
from datetime import datetime, timedelta, timezone

import numpy as np

WS = "<WORKSPACE>"
RUNNER_DIR = os.environ.get("P80_RUNNER_DIR", f"{WS}/scheduled-actions/🔬-p78-shadow-전진/runner")
STATE_DIR = os.environ.get("P80_STATE_DIR", f"{WS}/scheduled-actions/🔬-p78-shadow-전진/state")
WORK = f"{WS}/research/.p80_track_b"
OUT_JSON = f"{WS}/research/test_results/verify_p80_track_b_20261123.json"
KST = timezone(timedelta(hours=9))

sys.path.insert(0, RUNNER_DIR)
import p79_shadow as P          # noqa: E402

RESULTS = []


def rec(tid, name, expectation, got, ok, evidence=None):
    RESULTS.append(dict(id=tid, name=name, expectation=expectation, got=got, pass_=bool(ok),
                        evidence=evidence))


def bars(n, t0, o=100.0, h=100.5, l=99.5, c=100.2, v=1e6):
    ts = np.array([t0 + 60 * i for i in range(n)], np.int64)
    return dict(ts=ts, o=np.full(n, o, float), h=np.full(n, h, float),
                l=np.full(n, l, float), c=np.full(n, c, float), v=np.full(n, v, float),
                mins=np.zeros(n, np.int32), days=np.zeros(n, np.int32))


def fake_loader(store_bars, receipts=None, scan_empty=False):
    receipts = receipts or {}

    def loader(market, mode, now_ts, symbols=None, fresh=True, deadline=None,
               active_sec=600, start_index=0):
        if symbols is None and fresh and scan_empty:
            return {}, {}, dict(n_symbols=0, n_loaded=0, n_stale=0, truncated=0,
                                listing_ms=0.0, next_index=0)
        st, rc = {}, {}
        for s in (symbols if symbols is not None else list(store_bars)):
            b = store_bars.get(s)
            if b is None:
                continue
            m = b["ts"] <= int(now_ts)
            if not m.any():
                continue
            st[s] = {k: (np.asarray(v)[m] if hasattr(v, "__len__") and len(v) == len(b["ts"]) else v)
                     for k, v in b.items()}
            rc[s] = {int(t): int(r) for t, r in receipts.get(s, {}).items() if int(t) <= int(now_ts)}
        return st, rc, dict(n_symbols=len(store_bars), n_loaded=len(st), n_stale=0,
                            truncated=0, listing_ms=0.0, next_index=0)
    return loader


def fresh_db(tag):
    d = os.path.join(WORK, "test_state", tag)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, "p78_shadow.db")


# ───────────────────────────────────────────── 1. 분 중간 만기 경계 회귀시험
def t1_boundary():
    T0 = 1795440000                       # 분에 정렬된 기준 시각
    e_ts = T0 + 43                        # 43초 진입(분 중간)
    e_px = 100.0
    tp_px = e_px * (1 + P.TP_PCT / 100.0)
    sl_px = e_px * (1 - P.SL_PCT / 100.0)
    i7200 = 7200 // 60                    # 7,200~7,260초 봉
    far = T0 + 7300

    # (a) 지시서 사례: 43초 진입 → 7,243초 만기 → 7,260초 종료 봉에서만 목표가 관측
    d = bars(125, T0)
    d["h"][i7200] = 102.5
    r = P.settle_one(d, e_ts, e_px, tp_px, sl_px, far, None)
    ok = (r["status"] == "SETTLED" and r["reason"] == "BOUNDARY_AMBIGUOUS"
          and int(r["exit_ts"]) == e_ts + P.MAX_HOLD_SEC
          and abs(float(r["exit_px"]) - float(d["c"][i7200 - 1])) < 1e-9
          and abs(float(r["net_pct"]) - 0.2) < 1e-6
          and r.get("net_alt") is not None and abs(float(r["net_alt"]) - 2.0) < 1e-6
          and int(r.get("boundary", 0)) == 1)
    rec("T1a", "지시서 사례(43초 진입→7,243초 만기, 7,260초 봉에서만 목표가 관측)",
        "BOUNDARY_AMBIGUOUS, TP 확정 금지, 경계 직전 종가(100.2) 확정, net_alt=+2.00%",
        {k: r.get(k) for k in ("status", "reason", "exit_ts", "exit_px", "net_pct", "net_alt",
                               "boundary", "note", "obs_bars")}, ok,
        dict(entry_ts=e_ts, deadline=e_ts + P.MAX_HOLD_SEC, boundary_bar_ts=int(d["ts"][i7200]),
             boundary_bar_high=102.5, prev_close=float(d["c"][i7200 - 1])))

    # (b) 경계 봉에서 TP·SL 동시 접촉 → 손절 우선(보수)
    d = bars(125, T0)
    d["h"][i7200] = 102.5
    d["l"][i7200] = 98.0
    r = P.settle_one(d, e_ts, e_px, tp_px, sl_px, far, None)
    ok = (r["reason"] == "BOUNDARY_AMBIGUOUS" and abs(float(r["exit_px"]) - sl_px) < 1e-9
          and r.get("net_alt") is not None and int(r.get("boundary", 0)) == 1)
    rec("T1b", "경계 봉에서 TP·SL 동시 접촉", "SL 보수 확정 + net_alt=TP",
        {k: r.get(k) for k in ("reason", "exit_px", "net_pct", "net_alt", "note")}, ok)

    # (c) 경계 봉에서 SL 만 접촉
    d = bars(125, T0)
    d["l"][i7200] = 98.0
    r = P.settle_one(d, e_ts, e_px, tp_px, sl_px, far, None)
    ok = (r["reason"] == "BOUNDARY_AMBIGUOUS" and abs(float(r["exit_px"]) - sl_px) < 1e-9
          and int(r.get("boundary", 0)) == 1)
    rec("T1c", "경계 봉에서 SL 만 접촉", "BOUNDARY_AMBIGUOUS · SL 확정",
        {k: r.get(k) for k in ("reason", "exit_px", "net_pct", "note")}, ok)

    # (d) 경계 봉에서 아무 접촉 없음 → 만기 시각 종가 미관측 → 경계 직전 종가
    d = bars(125, T0)
    r = P.settle_one(d, e_ts, e_px, tp_px, sl_px, far, None)
    ok = (r["reason"] == "TIME" and int(r.get("boundary", 0)) == 1
          and abs(float(r["exit_px"]) - float(d["c"][i7200 - 1])) < 1e-9)
    rec("T1d", "경계 봉 무접촉", "TIME · 경계 직전 종가 · boundary=1",
        {k: r.get(k) for k in ("reason", "exit_px", "net_pct", "boundary", "note")}, ok)

    # (e) 만기 직전 완결 봉(7,140~7,200)에서 TP → 정상 TP 확정(과잉 억제 없음)
    d = bars(125, T0)
    d["h"][i7200 - 1] = 102.5
    r = P.settle_one(d, e_ts, e_px, tp_px, sl_px, far, None)
    ok = (r["reason"] == "TP" and abs(float(r["exit_px"]) - tp_px) < 1e-9
          and int(r.get("boundary", 0)) == 0)
    rec("T1e", "만기 직전 완결 봉에서 TP", "TP 정상 확정(boundary=0)",
        {k: r.get(k) for k in ("reason", "exit_ts", "exit_px", "net_pct")}, ok)

    # (f) 경계 봉 미완성(만기 직후) → 확정하지 않고 OPEN
    d = bars(125, T0)
    d["h"][i7200] = 102.5
    r = P.settle_one(d, e_ts, e_px, tp_px, sl_px, e_ts + P.MAX_HOLD_SEC + 2, None)
    ok = (r["status"] == "OPEN" and r.get("note") == "boundary_bar_incomplete")
    rec("T1f", "경계 봉 미완성 시점", "OPEN(boundary_bar_incomplete) — 조기 확정 금지",
        {k: r.get(k) for k in ("status", "note", "obs_bars")}, ok)

    # (g) 분 정렬 진입(43초 아님) → 만기도 분 정렬 → 경계 봉 없음(오탐 없음)
    d = bars(125, T0)
    d["h"][i7200] = 102.5
    r = P.settle_one(d, T0, e_px, tp_px, sl_px, far, None)
    ok = (r["reason"] == "TIME" and int(r.get("boundary", 0)) == 0
          and abs(float(r["exit_px"]) - float(d["c"][i7200 - 1])) < 1e-9)
    rec("T1g", "분 정렬 진입(T0) → 만기 T0+7200", "경계 봉 미발생 · TIME 종가 확정",
        {k: r.get(k) for k in ("reason", "exit_ts", "exit_px", "boundary")}, ok)

    # (h) 일반 봉 동일봉 TP·SL → 기존 AMBIGUOUS_ORDER 유지
    d = bars(30, T0)
    e30 = T0 + 43
    d["h"][2] = 102.5
    d["l"][2] = 98.0
    r = P.settle_one(d, e30, e_px, tp_px, sl_px, T0 + 400, None)
    ok = (r["reason"] == "AMBIGUOUS_ORDER" and abs(float(r["exit_px"]) - sl_px) < 1e-9)
    rec("T1h", "일반 봉 동일봉 TP·SL", "AMBIGUOUS_ORDER · SL 보수(기존 계약 유지)",
        {k: r.get(k) for k in ("reason", "exit_px", "net_pct", "net_alt")}, ok)

    # (i) 세션 종료(분 정렬) 경로 유지
    d = bars(30, T0)
    sess_end = T0 + 300
    r = P.settle_one(d, e30, e_px, tp_px, sl_px, sess_end + 5, sess_end)
    ok = (r["reason"] == "SESSION_END" and abs(float(r["exit_px"]) - float(d["c"][4])) < 1e-9)
    rec("T1i", "세션 종료 정산", "SESSION_END · 마지막 완결 봉 종가",
        {k: r.get(k) for k in ("reason", "exit_ts", "exit_px")}, ok)


# ───────────────────────────────────────────── 2. 발송 큐: 신규 신호 → 실패 → 재시도 → 1회 성공
class StubSender:
    def __init__(self, results):
        self.results = list(results)
        self.calls = []

    def __call__(self, body):
        self.calls.append(body)
        ok = self.results.pop(0) if self.results else True
        return (True, None) if ok else (False, "stub_network_error")


def t2_retry_and_queue():
    db = fresh_db("t2_retry")
    con = P.open_state(db)
    con.close()
    T0 = 1795440000
    sym = "KRW-TSTQUEUE"
    d0 = bars(140, T0)
    store = {sym: d0}
    receipts = {sym: {int(t): int(t) + 2 for t in d0["ts"]}}
    now1 = int(d0["ts"][-1]) + 60

    # 점수·패턴은 시험 대역(test double)로 대체하고 큐·발송 경로는 실제 코드를 쓴다.
    orig_score, orig_flags = P.score_one, P.FE.pattern_flags_at
    P.score_one = lambda ver, feats: 0.99
    P.FE.pattern_flags_at = lambda f, c_i, floor: {p: True for p in P.FE.PATTERNS}
    try:
        stub = StubSender([False, True, True])
        P.tick(["UP"], db, now_ts=now1, max_sec=20, loader=fake_loader(store, receipts), sender=stub)
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        sig = con.execute("SELECT sig_id,status,gate,fill_basis FROM signals").fetchall()
        nrow = con.execute("SELECT id,kind,sent_at,attempts FROM notified").fetchall()
        con.close()
        ok1 = (len(sig) == 1 and sig[0][1] == "PENDING_ENTRY" and sig[0][2] == "OK"
               and sig[0][3] == P.FILL_BASIS
               and len(nrow) == 1 and nrow[0][0] == sig[0][0] and nrow[0][2] is None
               and int(nrow[0][3]) == 1 and len(stub.calls) == 1)
        rec("T2a", "신규 신호 1건 → 발송 실패 회차",
            "signals 1건(PENDING_ENTRY, fill_basis=BAR_MOCK) · notified 1건 sent_at NULL · attempts 1 · 전송시도 1",
            dict(signals=sig, notified=nrow, sends=len(stub.calls)), ok1,
            dict(signal_id=sig[0][0] if sig else None, first_body=stub.calls[0] if stub.calls else None))

        # 다음 회차: 신규 신호 0건(같은 봉 자료, 커서 이미 소진) → 미발송 큐 재시도 → 성공 1회
        P.tick(["UP"], db, now_ts=now1 + 300, max_sec=20, loader=fake_loader(store, receipts), sender=stub)
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        nrow2 = con.execute("SELECT id,sent_at,attempts FROM notified").fetchall()
        nlast = con.execute("SELECT api_ok,n_signals,n_expired,n_exits,ids FROM notify_log "
                            "ORDER BY rowid DESC LIMIT 1").fetchone()
        nsig2 = con.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
        t2 = con.execute("SELECT n_signals FROM ticks ORDER BY rowid DESC LIMIT 1").fetchone()
        con.close()
        ok2 = (len(stub.calls) == 2 and nsig2 == 1 and nrow2[0][1] is not None
               and int(nrow2[0][2]) == 2 and int(t2[0]) == 0 and nlast[0] == 1)
        rec("T2b", "신규 0건 회차 → 미발송 기존 ID 재시도 → 성공 1회",
            "전송시도 2회 · 신규 신호 0건 · sent_at 기록 · attempts 2 · notify_log api_ok=1",
            dict(sends=len(stub.calls), signals=nsig2, tick_new_signals=t2[0], notified=nrow2,
                 notify_log=nlast), ok2,
            dict(second_body=stub.calls[1] if len(stub.calls) > 1 else None))

        # 세 번째 회차: 신규 신호·미발송 신호 알림은 없고, 대기 신호가 만료되어 만료 알림만 1회
        P.tick(["UP"], db, now_ts=now1 + 600, max_sec=20, loader=fake_loader(store, receipts), sender=stub)
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        nlog = con.execute("SELECT api_ok,n_signals,n_expired,ids FROM notify_log ORDER BY rowid").fetchall()
        sig_msgs = [r for r in nlog if r[0] == 1 and r[1] == 1 and sig[0][0] in r[3]]
        st3 = con.execute("SELECT status FROM signals WHERE sig_id=?", (sig[0][0],)).fetchone()
        con.close()
        ok3 = (len(sig_msgs) == 1 and nlog[-1][2] == 1 and nlog[-1][1] == 0
               and st3[0] == "EXPIRED_NO_FILL")
        rec("T2c", "재발송 없음(중복 가드) + 대기 신호 만료 알림",
            "같은 신호 알림 성공 1회만 · 세 번째 회차는 만료 알림 1건(n_signals=0)",
            dict(sends=len(stub.calls), notify_log=nlog, signal_status=st3[0]), ok3)
    finally:
        P.score_one, P.FE.pattern_flags_at = orig_score, orig_flags


# ───────────────────────────────────────────── 3. 만료(EXPIRED_NO_FILL) 알림
def t3_expiry_notice():
    db = fresh_db("t3_expiry")
    con = P.open_state(db)
    T0 = 1795440000
    sym = "KRW-EXPTEST"
    bar_ts = T0 + 600
    cdone = bar_ts + 62
    sig_id = f"P78_UP_PATTERN_LRQ80_V1|UP|{sym}|{bar_ts}"
    con.execute("INSERT INTO signals(sig_id,version,market,symbol,pattern,score,threshold,bar_start_ts,"
                "bar_confirm_ts,first_received_ts,calc_done_ts,decision_ts,entry_plan_ts,signal_close,"
                "gate,status,status_note,created_at,fill_basis) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (sig_id, "V1", "UP", sym, "P1_QUIET_BOTTOM", 0.5, 0.4, bar_ts, bar_ts + 60, bar_ts + 61,
                 cdone, cdone, cdone + 60, 30.5, "OK", "PENDING_ENTRY", "created",
                 "2026-11-23 22:00:00", P.FILL_BASIS))
    con.commit()
    con.close()
    # 수신 영수증이 유효시간(300초) 안에 하나도 없는 자료
    d = bars(140, T0)
    store = {sym: d}
    stub = StubSender([True, True, True])
    P.tick(["UP"], db, now_ts=cdone + 400, max_sec=20, loader=fake_loader(store, {}, scan_empty=True),
           sender=stub)
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    st = con.execute("SELECT status,status_note FROM signals WHERE sig_id=?", (sig_id,)).fetchone()
    nq = con.execute("SELECT id,kind,sent_at FROM notified WHERE id LIKE 'expired:%'").fetchall()
    nlog = con.execute("SELECT n_expired,api_ok FROM notify_log ORDER BY rowid DESC LIMIT 1").fetchone()
    con.close()
    body = stub.calls[0] if stub.calls else ""
    ok = (st[0] == "EXPIRED_NO_FILL" and len(nq) == 1 and nq[0][2] is not None
          and nlog and int(nlog[0]) == 1 and "EXPIRED_NO_FILL" in body and "만료" in body)
    rec("T3a", "만료된 매수 신호 알림", "EXPIRED_NO_FILL + 만료 알림 1건(만료 섹션 포함)",
        dict(status=st, notified=nq, notify_log=nlog), ok, dict(body=body))

    # 만료 알림 중복 가드: 다음 회차 재발송 없음
    P.tick(["UP"], db, now_ts=cdone + 700, max_sec=20, loader=fake_loader(store, {}, scan_empty=True),
           sender=stub)
    ok2 = len(stub.calls) == 1
    rec("T3b", "만료 알림 중복 가드", "다음 회차 재발송 0", dict(sends=len(stub.calls)), ok2)


# ───────────────────────────────────────────── 4. 운영 원장 연속성(사본에서 실행)
def t4_continuity():
    src = f"{WORK}/backup/p78_shadow.db.bak"
    db = fresh_db("t4_continuity")
    shutil.copy2(src, db)
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    before = dict(signals=con.execute("SELECT COUNT(*) FROM signals").fetchone()[0],
                  exits=con.execute("SELECT COUNT(*) FROM exits").fetchone()[0],
                  ticks=con.execute("SELECT COUNT(*) FROM ticks").fetchone()[0],
                  ids=con.execute("SELECT COUNT(*) FROM (SELECT sig_id FROM signals UNION "
                                  "SELECT sig_id FROM exits)").fetchone()[0])
    con.close()
    stub = StubSender([True])
    import time as _t
    t0 = _t.time()
    P.tick(["UP"], db, now_ts=int(_t.time()), max_sec=38, sender=stub)
    el = round(_t.time() - t0, 1)
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    after = dict(signals=con.execute("SELECT COUNT(*) FROM signals").fetchone()[0],
                 exits=con.execute("SELECT COUNT(*) FROM exits").fetchone()[0],
                 ticks=con.execute("SELECT COUNT(*) FROM ticks").fetchone()[0])
    dup = con.execute("SELECT sig_id,COUNT(*) c FROM signals GROUP BY sig_id HAVING c>1").fetchall()
    cols_s = {r[1] for r in con.execute("PRAGMA table_info(signals)")}
    cols_e = {r[1] for r in con.execute("PRAGMA table_info(exits)")}
    last = con.execute("SELECT tick_id,n_symbols,session_state,errors FROM ticks ORDER BY rowid DESC "
                       "LIMIT 1").fetchone()
    con.close()
    ok = (after["ticks"] == before["ticks"] + 1 and after["signals"] >= before["signals"]
          and not dup and {"fill_basis", "notify_state"} <= cols_s
          and {"boundary", "boundary_policy", "boundary_src", "exit_basis"} <= cols_e)
    rec("T4", "운영 원장 사본에서 실제 1회 실행", "tick +1 · 기존 신호/청산 보존 · 중복 sig 0 · 마이그레이션 적용",
        dict(before=before, after=after, duplicates=dup, elapsed_sec=el, last_tick=last), ok)


# ─────────────────────────────────────────── 5. 휴장 시장 시간 회수(스캔 시장 예산 확대)
def t5_budget_alloc():
    db = fresh_db("t5_budget")
    con = P.open_state(db)
    con.close()
    T0 = 1795440000
    seen = {}
    tstate = {"t": 0.0}
    orig_run, orig_possible = P.run_market, P.market_scan_possible

    def spy(market, con_, now_ts, ver, deadline, **kw):
        seen[market] = deadline - tstate["t"]
        return orig_run(market, con_, now_ts, ver, deadline, **kw)

    def poss(market, now_ts):
        if market == "KR":
            return False, "CLOSED"
        return True, "IN_SESSION"

    import time as _time
    P.run_market, P.market_scan_possible = spy, poss
    try:
        tstate["t"] = _time.time()
        P.tick(["UP", "KR", "US"], db, now_ts=T0, max_sec=38,
               loader=fake_loader({}, {}, scan_empty=True), sender=StubSender([True]))
    finally:
        P.run_market, P.market_scan_possible = orig_run, orig_possible
    ok = (seen.get("UP", 0) >= 9.5 and seen.get("KR", 99) <= 3.5 and len(seen) == 3)
    rec("T5", "휴장(KR) 시장 시간을 스캔 시장으로 회수",
        "UP 예산 ≥ 9.5초(기존 6.84초) · KR ≤ 3.5초 · 3시장 모두 회차 기록",
        {k: round(v, 2) for k, v in seen.items()}, ok)


TESTS = [t1_boundary, t2_retry_and_queue, t3_expiry_notice, t4_continuity, t5_budget_alloc]


def main():
    os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
    for fn in TESTS:
        try:
            fn()
        except Exception:
            rec(fn.__name__, fn.__name__, "예외 없이 완료",
                traceback.format_exc().splitlines()[-3:], False)
    n = len(RESULTS)
    npass = sum(1 for r in RESULTS if r["pass_"])
    payload = dict(
        title="제80차 트랙B 독립 검증(분 중간 만기 경계·재시도/만료 알림·원장 연속성)",
        generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        runner=f"{RUNNER_DIR}/p79_shadow.py",
        runner_sha256=__import__("hashlib").sha256(open(f"{RUNNER_DIR}/p79_shadow.py", "rb").read()).hexdigest(),
        policy=dict(name=P.BOUNDARY_POLICY, doc=P.BOUNDARY_POLICY_DOC, fill_basis=P.FILL_BASIS),
        constants=dict(MAX_HOLD_SEC=P.MAX_HOLD_SEC, TP_PCT=P.TP_PCT, SL_PCT=P.SL_PCT,
                       ENTRY_VALID_SEC=P.ENTRY_VALID_SEC, BOUNDARY_POLICY=P.BOUNDARY_POLICY),
        telegram_note="모든 발송 시험은 sender stub 으로 수행 — 실제 사용자 텔레그램 발송 0건",
        total=n, passed=npass, failed=n - npass, all_pass=(n == npass),
        results=[{k: (v if k != "pass_" else None) for k, v in r.items() if k != "pass_"}
                 | {"pass": r["pass_"]} for r in RESULTS])
    with open(OUT_JSON, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=1, default=str)
    for r in RESULTS:
        print(("PASS" if r["pass_"] else "FAIL"), r["id"], r["name"])
        if not r["pass_"]:
            print("   expected:", r["expectation"])
            print("   got:", json.dumps(r["got"], ensure_ascii=False, default=str)[:600])
    print(f"\n{npass}/{n} passed → {OUT_JSON}")
    return 0 if npass == n else 1


if __name__ == "__main__":
    sys.exit(main())
