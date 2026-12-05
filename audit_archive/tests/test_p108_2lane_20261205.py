#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P108 2-lane 분리 — 전수 패리티 시험 (2026-12-05).

배경(실측)
  12-05 17:45 회차: `full_load=true, read_done=4, new=0, budget_hit=true`, 표본 마지막 적재 **12-04 04:48**.
  `full` 모드가 회차의 읽기 창을 20종목 × 10일로 고정해(콜드 29초) 예산이 처리 전에 끊겼고, 그 커서가
  다시 그 자리로 돌아와 **38시간 신규 표본 0행**이었다. latest lane 이 full 에 막힌 것이 원인이다.

이 시험이 고정하는 것
  T1 lane 우선순위 — 역사 백로그가 남아 있어도 첫 회차에 latest(최신 mature) 표본이 나온다.
  T2 멀티회차 패리티 — 아주 작은 예산으로 여러 회차(중단·재개 포함)를 돌린 최종 표본 집합·값이
     한 번의 큰 예산 실행과 같다(ID 중복 0).
  T3 budget kill — 회차가 읽기/처리 도중 잘려도 이미 쓴 종목만 frontier 가 전진하고, 다음 회차가
     같은 자리에서 이어 최종 집합이 같다.
  T4 crash/restart — 회차 중간 예외(프로세스 사망 모사) 후 재시작해도 같은 결과.
  T5 late receipt — 수신기록이 늦게 들어오는 봉은 먼저 판단하지 않고(pending) 기다렸다가,
     도착 후 판단한 값이 처음부터 있던 기준과 같다. look-ahead 0(entry_ts ≥ received_at).
  T6 KST 자정 — 자정을 걸친 창에서 f13 이 '그 날 첫 관측봉 종가' 기준으로 정확하다.
  T7 full 동시 — latest 와 backfill 이 같은 회차에 같은 종목을 덮어도 (symbol,bar_ts) 중복이 0.
  T8 pending 24h — 삭제되지 않고 `p108_unresolved` 로 격리된다.
  T9 f13 회귀 — 종전 엔진(자정 정렬)과 f13 값이 같다(정의 변경 아님).

합성 DB 만 쓴다(운영 DB 는 mode=ro 로도 열지 않는다).
실행: python3 research/tests/test_p108_2lane_20261205.py
종료 코드 0 = PASS, 1 = FAIL.
"""
from __future__ import annotations

import importlib.util
import json
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

import numpy as np

WS = "/workspace"
DEV = os.path.join(WS, "research", ".p108_2lane_dev")
sys.path.insert(0, DEV)
import p108_engine as E                      # noqa: E402  (2-lane 구현)

KST = timezone(timedelta(hours=9))
TMP = os.path.join(WS, "tmp", "p108_2lane_test")
MARKETS = ("KRW-AAA", "KRW-BBB", "KRW-CCC", "KRW-DDD", "KRW-EEE", "KRW-FFF")
RESULT = {"test": "p108_2lane", "at": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
          "checks": {}, "fails": []}


def ok(name, **detail):
    RESULT["checks"][name] = dict(status="PASS", **detail)
    bits = " ".join(f"{k}={v}" for k, v in detail.items() if not isinstance(v, (dict, list)))
    print(f"  [PASS] {name} {bits}")


def fail(name, msg):
    RESULT["fails"].append(f"{name}: {msg}")
    RESULT["checks"][name] = dict(status="FAIL", detail=str(msg)[:900])
    print(f"  [FAIL] {name}: {msg}")


# ── 합성 원천 ────────────────────────────────────────────────────────────────
def build_bars_db(path, markets=MARKETS, n_bars=1500, end_ago_min=3, receipt_delay_s=66,
                  no_receipt_window=None, seed=7):
    """봉·수신기록·수집기 원장을 만든다. no_receipt_window=(ts_from, ts_to) 구간은 수신기록을 뺀다."""
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.execute("create table candles_1m(market text, ts_utc text, open real, high real, low real,"
              " close real, volume real, trade_price real, primary key(market, ts_utc))")
    c.execute("create table bar_receipts(market text, bar_ts integer, received_at integer,"
              " primary key(market, bar_ts))")
    c.execute("create table market_visit(market text primary key, last_bar_ts integer)")
    end = int(time.time()) // 60 * 60 - end_ago_min * 60
    ts0 = end - (n_bars - 1) * 60
    rows, recs = [], []
    for mi, mk in enumerate(markets):
        rng = np.random.default_rng(seed + mi)
        px = 1000.0 + 100.0 * mi
        for i in range(n_bars):
            ts = ts0 + i * 60
            px *= 1.0 + 0.0008 + float(rng.normal(0, 0.0009))
            o = px
            cl = px * (1.0 + float(rng.normal(0, 0.0006)))
            h = max(o, cl) * (1.0 + abs(float(rng.normal(0, 0.0004))))
            lo = min(o, cl) * (1.0 - abs(float(rng.normal(0, 0.0004))))
            vol = 10.0 + abs(float(rng.normal(0, 3.0)))
            rows.append((mk, datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                         o, h, lo, cl, vol, cl * vol))
            if no_receipt_window and no_receipt_window[0] <= ts <= no_receipt_window[1]:
                pass
            else:
                recs.append((mk, ts, ts + receipt_delay_s))
            px = cl
    c.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?)", rows)
    c.executemany("insert into bar_receipts values(?,?,?)", recs)
    c.executemany("insert into market_visit values(?,?)", [(m, ts0 + (n_bars - 1) * 60) for m in markets])
    c.commit()
    c.close()
    return dict(ts0=ts0, ts1=ts0 + (n_bars - 1) * 60, n_bars=n_bars)


def add_receipts(path, ts_from, ts_to, delay_s=66):
    c = sqlite3.connect(path)
    mk = [r[0] for r in c.execute("select distinct market from candles_1m")]
    rows = []
    for m in mk:
        for (ts,) in c.execute("select ts_utc from candles_1m where market=? and ts_utc>=? and ts_utc<=?",
                               (m, datetime.fromtimestamp(ts_from, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                                datetime.fromtimestamp(ts_to, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"))):
            t = int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
            rows.append((m, t, t + delay_s))
    c.executemany("insert or ignore into bar_receipts values(?,?,?)", rows)
    c.commit()
    c.close()
    return len(rows)


def prep_state(path, markets=MARKETS, reset_full=True):
    if os.path.exists(path):
        shutil.rmtree(path)
    os.makedirs(path)
    c = E.db_open(E.Path(path) / "p108_engine.db")
    E.meta_set(c, "market_list", json.dumps(sorted(markets)))
    E.meta_set(c, "market_list_at", time.time())
    if reset_full:
        E.meta_set(c, "last_full_load", "0")
    c.commit()
    return c


def set_env(bars_path, micro_path="/nonexistent/micro.db", now_ts=None):
    os.environ["P108_BARS_DB"] = bars_path
    os.environ["P108_MICRO_DB"] = micro_path
    if now_ts is not None:
        os.environ["P108_NOW_TS"] = str(int(now_ts))
    E.BARS_DB = E.Path(bars_path)
    E.MICRO_DB = E.Path(micro_path)


def rows_of(c):
    return c.execute("select symbol, bar_ts, price, f13, x5_gross, span60, entry_ts, cov120"
                     " from p108_samples order by symbol, bar_ts").fetchall()


def key_of(rows):
    return {(r[0], int(r[1])) for r in rows}


def values_close(a, b, tol=1e-5):
    """같은 (symbol,bar_ts) 의 값 비교 — 부동소수 허용오차. 키 집합이 다르면 (False, 사유)."""
    ka, kb = key_of(a), key_of(b)
    if ka != kb:
        return False, f"keys differ: only_a={len(ka - kb)} only_b={len(kb - ka)}"
    da = {(r[0], int(r[1])): r for r in a}
    db = {(r[0], int(r[1])): r for r in b}
    worst = 0.0
    for k in ka:
        for i, nm in ((2, "price"), (3, "f13"), (4, "x5"), (5, "span60")):
            x, y = da[k][i], db[k][i]
            if x is None or y is None:
                if x is not y:
                    return False, f"{k} {nm} null mismatch {x}/{y}"
                continue
            d = abs(float(x) - float(y))
            worst = max(worst, d)
            if d > tol:
                return False, f"{k} {nm} {x} vs {y} (d={d})"
    return True, worst


def converge(c, bars_path, budget_s=90.0, max_rounds=40, micro=None):
    """backfill cycle 이 끝날 때까지 회차를 반복한다(기준 집합).

    '새 표본 0' 으로 멈추면 안 된다 — backfill 은 자료가 없는 구간을 지나며 frontier 만 전진하는
    회차가 있고(새 행 0), 남은 종목은 아직 시작도 안 했을 수 있다.
    """
    st = None
    for i in range(max_rounds):
        t0 = time.monotonic()
        st = E.build_samples(c, E.Path(bars_path), micro, 10, rebuild=False,
                             budget_end=t0 + budget_s, hard_end=t0 + budget_s + 6)
        lb = (st.get("lanes") or {}).get("backfill") or {}
        if lb.get("cycle_done"):
            break
    return st, i + 1


def run_rounds(c, bars_path, rounds, budget_s, micro=None, hard_extra=4.0, hook=None):
    """작은 예산으로 여러 회차. hook(round_idx) 이 예외를 던지면 회차 중단(사망 모사)."""
    out = []
    for i in range(rounds):
        t0 = time.monotonic()
        try:
            if hook:
                hook(i)
            st = E.build_samples(c, E.Path(bars_path), micro, 10, rebuild=False,
                                 budget_end=t0 + budget_s, hard_end=t0 + budget_s + hard_extra)
        except RuntimeError as exc:            # 사망 모사
            st = dict(crashed=str(exc), lanes={}, new=0)
        out.append(st)
    return out


# ── T1: latest 우선 ─────────────────────────────────────────────────────────
def t1_lane_priority(bars_path):
    print("\n[1] lane 우선순위 — 역사 백로그가 있어도 최신 mature 표본이 먼저 나오는가")
    set_env(bars_path)
    c = prep_state(os.path.join(TMP, "s_t1"))
    try:
        st = E.build_samples(c, E.Path(bars_path), None, 10, rebuild=False,
                             budget_end=time.monotonic() + 1.2, hard_end=time.monotonic() + 5)
        la = (st.get("lanes") or {}).get("latest") or {}
        lb = (st.get("lanes") or {}).get("backfill") or {}
        new_latest = int(la.get("new") or 0)
        last_ts = int(c.execute("select max(bar_ts) from p108_samples").fetchone()[0] or 0)
        now = int(time.time())
        lat_min = (now - last_ts) / 60.0 if last_ts else None
        # latest 표본이 나왔고, 그 최신 bar 가 15분 안쪽이며, backfill 도 자기 frontier 를 만들었다.
        # mature 판단봉은 정의상 now-132분 이전이다(120분 지평 + 여유). 145분 안쪽이면 정상.
        good = (new_latest > 0 and lat_min is not None and lat_min <= 145
                and lb.get("markets_pending") is not None)
        det = dict(new_latest=new_latest, latest_max_bar_min_ago=(round(lat_min, 1) if lat_min else None),
                   latest_sec=la.get("sec"), backfill_new=int(lb.get("new") or 0),
                   backfill_sec=lb.get("sec"))
        if good:
            ok("latest_first_under_backlog", **det)
        else:
            fail("latest_first_under_backlog", json.dumps(det, ensure_ascii=False))
    finally:
        c.close()


# ── T2: 멀티회차 패리티 ─────────────────────────────────────────────────────
def t2_multi_round_parity(bars_path):
    print("\n[2] 멀티회차 패리티 — 작은 예산 여러 회차 vs 한 번의 큰 예산")
    set_env(bars_path)
    cb = prep_state(os.path.join(TMP, "s_t2_base"))
    cm = prep_state(os.path.join(TMP, "s_t2_multi"))
    try:
        stb, n_rounds = converge(cb, bars_path)
        # 작은 예산 회차 — cycle 이 끝날 때까지(최대 200회). 회차마다 frontier 만큼만 전진한다.
        for _ in range(200):
            t0 = time.monotonic()
            stm = E.build_samples(cm, E.Path(bars_path), None, 10, rebuild=False,
                                  budget_end=t0 + 0.9, hard_end=t0 + 4)
            if ((stm.get("lanes") or {}).get("backfill") or {}).get("cycle_done"):
                break
        rb, rm = rows_of(cb), rows_of(cm)
        same, info = values_close(rb, rm)
        dup = cm.execute("select count(*) from (select symbol,bar_ts,count(*) n from p108_samples"
                         " group by 1,2 having n>1)").fetchone()[0]
        det = dict(base_rows=len(rb), multi_rows=len(rm), base_new=stb.get("new"), base_rounds=n_rounds,
                   dup=dup, delta=(round(info,8) if isinstance(info, float) else str(info)[:160]))
        if same and dup == 0 and len(rb) > 200:
            ok("multi_round_parity", **det)
        else:
            fail("multi_round_parity", json.dumps(det, ensure_ascii=False)[:700])
    finally:
        cb.close()
        cm.close()


# ── T3: budget kill ─────────────────────────────────────────────────────────
def t3_budget_kill(bars_path):
    print("\n[3] budget kill — 잘린 회차 뒤에도 같은 집합으로 수렴하는가")
    set_env(bars_path)
    cb = prep_state(os.path.join(TMP, "s_t3_base"))
    ck = prep_state(os.path.join(TMP, "s_t3_kill"))
    try:
        converge(cb, bars_path)
        orig = E._read_bars_chunked
        state = {"n": 0}

        def truncated(b, markets, *a, **kw):
            state["n"] += 1
            bars, rec, hit, done = orig(b, markets, *a, **kw)
            if state["n"] % 3 == 0 and len(done) > 1:
                keep = set(done[:max(1, len(done) // 3)])
                bars = bars[bars.market.isin(keep)]
                rec = rec[rec.market.isin(keep)]
                done = [d for d in done if d in keep]
                hit = True
            return bars, rec, hit, done

        E._read_bars_chunked = truncated
        for _ in range(200):
            t0 = time.monotonic()
            stk = E.build_samples(ck, E.Path(bars_path), None, 10, rebuild=False,
                                  budget_end=t0 + 1.0, hard_end=t0 + 4)
            if ((stk.get("lanes") or {}).get("backfill") or {}).get("cycle_done"):
                break
        E._read_bars_chunked = orig
        rb, rk = rows_of(cb), rows_of(ck)
        same, info = values_close(rb, rk)
        det = dict(base_rows=len(rb), kill_rows=len(rk), delta=(round(info,8) if isinstance(info, float) else str(info)[:160]))
        if same and len(rb) > 200:
            ok("budget_kill_converges", **det)
        else:
            fail("budget_kill_converges", json.dumps(det, ensure_ascii=False)[:700])
    finally:
        E._read_bars_chunked = E._read_bars_chunked if not callable(orig) else orig
        cb.close()
        ck.close()


# ── T4: crash/restart ───────────────────────────────────────────────────────
def t4_crash_restart(bars_path):
    print("\n[4] crash/restart — 회차 중간 예외 뒤 재시작 패리티")
    set_env(bars_path)
    cb = prep_state(os.path.join(TMP, "s_t4_base"))
    cc = prep_state(os.path.join(TMP, "s_t4_crash"))
    try:
        converge(cb, bars_path)
        orig = E._ingest_market
        state = {"round": 0, "calls": 0}

        def dying(*a, **kw):
            state["calls"] += 1
            if state["round"] == 2 and state["calls"] == 2:
                raise RuntimeError("simulated kill")
            return orig(*a, **kw)

        E._ingest_market = dying
        for i in range(200):
            state["round"] = i
            state["calls"] = 0
            try:
                t0 = time.monotonic()
                stc = E.build_samples(cc, E.Path(bars_path), None, 10, rebuild=False,
                                      budget_end=t0 + 1.0, hard_end=t0 + 4)
                if ((stc.get("lanes") or {}).get("backfill") or {}).get("cycle_done"):
                    break
            except RuntimeError:
                pass
        E._ingest_market = orig
        rb, rc = rows_of(cb), rows_of(cc)
        same, info = values_close(rb, rc)
        det = dict(base_rows=len(rb), crash_rows=len(rc), delta=(round(info,8) if isinstance(info, float) else str(info)[:160]))
        if same and len(rb) > 200:
            ok("crash_restart_parity", **det)
        else:
            fail("crash_restart_parity", json.dumps(det, ensure_ascii=False)[:700])
    finally:
        E._ingest_market = orig
        cb.close()
        cc.close()


# ── T5: late receipt ────────────────────────────────────────────────────────
def t5_late_receipt(bars_path_late, bars_path_full, win):
    print("\n[5] late receipt — 늦게 도착한 수신기록을 기다렸다가 같은 값으로 판단하는가")
    set_env(bars_path_late)
    cf = prep_state(os.path.join(TMP, "s_t5_full"))
    cl = prep_state(os.path.join(TMP, "s_t5_late"))
    try:
        converge(cf, bars_path_full)
        # 수신기록 없는 상태로 몇 회차 — 그 구간은 판단하지 않고 기다려야 한다.
        for _ in range(4):
            E.build_samples(cl, E.Path(bars_path_late), None, 10, rebuild=False,
                            budget_end=time.monotonic() + 1.2, hard_end=time.monotonic() + 5)
        n_before = cl.execute("select count(*) from p108_samples where bar_ts between ? and ?",
                              (win[0], win[1])).fetchone()[0]
        pend = cl.execute("select count(*) from p108_pending").fetchone()[0]
        add = add_receipts(bars_path_late, win[0], win[1], delay_s=66)
        for _ in range(200):
            t0 = time.monotonic()
            stl = E.build_samples(cl, E.Path(bars_path_late), None, 10, rebuild=False,
                                  budget_end=t0 + 1.2, hard_end=t0 + 5)
            if ((stl.get("lanes") or {}).get("backfill") or {}).get("cycle_done"):
                break
        rf, rl = rows_of(cf), rows_of(cl)
        same, info = values_close(rf, rl)
        br = sqlite3.connect(f"file:{bars_path_late}?mode=ro", uri=True)
        recs = {(m, int(t)): int(r) for m, t, r in br.execute("select market, bar_ts, received_at from bar_receipts")}
        br.close()
        bad_entry = 0
        for sym, bts, ets in cl.execute("select symbol, bar_ts, entry_ts from p108_samples"):
            rt = recs.get((sym, int(bts)))
            if rt is not None and int(ets) < int(rt):
                bad_entry += 1
        det = dict(added_receipts=add, rows_in_window_before_receipt=n_before, pending_rows=pend,
                   base_rows=len(rf), late_rows=len(rl), entry_before_receipt=bad_entry,
                   delta=(round(info,8) if isinstance(info, float) else str(info)[:160]))
        if same and bad_entry == 0 and n_before == 0 and len(rf) > 200:
            ok("late_receipt_parity", **det)
        else:
            fail("late_receipt_parity", json.dumps(det, ensure_ascii=False)[:800])
    finally:
        cf.close()
        cl.close()


# ── T6: KST 자정 ────────────────────────────────────────────────────────────
def t6_kst_midnight(bars_path):
    print("\n[6] KST 자정 — f13 이 '그 날 첫 관측봉 종가' 기준인가")
    set_env(bars_path)
    c = prep_state(os.path.join(TMP, "s_t6"))
    try:
        converge(c, bars_path)
        rows = c.execute("select symbol, bar_ts, price, f13, day_i from p108_samples").fetchall()
        if not rows:
            return fail("kst_midnight_f13", "no samples")
        b = sqlite3.connect(f"file:{bars_path}?mode=ro", uri=True)
        cache = {r[0]: r[1] for r in c.execute("select market||'|'||day_i, price from p108_dayopen")}
        worst, n_bad, days = 0.0, 0, set()
        for sym, ts, price, f13, di in rows:
            days.add(int(di))
            do = cache.get(f"{sym}|{int(di)}")
            if do is None:
                n_bad += 1
                continue
            exp = float(price) / float(do) - 1.0
            d = abs(exp - float(f13))
            worst = max(worst, d)
            if d > 2e-5:
                n_bad += 1
        # dayopen 캐시가 '그 날 첫 봉'인지 직접 확인
        mism = 0
        for sym in MARKETS:
            for (di, p) in c.execute("select day_i, price from p108_dayopen where market=?", (sym,)).fetchall():
                ds = datetime.fromtimestamp(int(di) * 86400 - 9 * 3600, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                r = b.execute("select close from candles_1m where market=? and ts_utc>=? order by ts_utc limit 1",
                              (sym, ds)).fetchone()
                if r is None or abs(float(r[0]) - float(p)) > 1e-9:
                    mism += 1
        b.close()
        det = dict(rows=len(rows), days=len(days), worst_f13_abs=worst, bad=n_bad, dayopen_mismatch=mism)
        if n_bad == 0 and mism == 0 and len(days) >= 2:
            ok("kst_midnight_f13", **det)
        else:
            fail("kst_midnight_f13", json.dumps(det, ensure_ascii=False))
    finally:
        c.close()


# ── T7: full 동시 ───────────────────────────────────────────────────────────
def t7_full_concurrent(bars_path):
    print("\n[7] full 동시 — latest·backfill 같은 회차 중복 0")
    set_env(bars_path)
    c = prep_state(os.path.join(TMP, "s_t7"))
    try:
        st = E.build_samples(c, E.Path(bars_path), None, 10, rebuild=False,
                             budget_end=time.monotonic() + 6.0, hard_end=time.monotonic() + 10)
        la = (st.get("lanes") or {}).get("latest") or {}
        lb = (st.get("lanes") or {}).get("backfill") or {}
        dup = c.execute("select count(*) from (select symbol,bar_ts,count(*) n from p108_samples"
                        " group by 1,2 having n>1)").fetchone()[0]
        idx = c.execute("select count(*) from sqlite_master where type='index'"
                        " and name='ux_p108_samples_sym_ts'").fetchone()[0]
        det = dict(latest_new=int(la.get("new") or 0), backfill_new=int(lb.get("new") or 0),
                   dup=dup, unique_index=bool(idx))
        if dup == 0 and la.get("new", 0) > 0 and lb.get("new", 0) > 0 and idx:
            ok("full_concurrent_dedup", **det)
        else:
            fail("full_concurrent_dedup", json.dumps(det, ensure_ascii=False))
    finally:
        c.close()


# ── T8: pending 24h → unresolved ────────────────────────────────────────────
def t8_pending_unresolved():
    print("\n[8] pending 24h — 삭제 대신 영속 unresolved 로 격리")
    c = prep_state(os.path.join(TMP, "s_t8"))
    try:
        old = int(time.time()) - 30 * 3600
        c.execute("insert or replace into p108_pending(market,oldest_ts,updated_at) values(?,?,?)",
                  ("KRW-AAA", old, "2026-12-04 00:00:00"))
        c.commit()
        E._expire_pending(c, {}, int(time.time()))
        n_p = c.execute("select count(*) from p108_pending where market='KRW-AAA'").fetchone()[0]
        row = c.execute("select bar_ts, reason, attempts from p108_unresolved where market='KRW-AAA'").fetchone()
        det = dict(pending_left=n_p, unresolved=row)
        if n_p == 0 and row and int(row[0]) == old and row[1] == "pending_expired_24h":
            ok("pending_to_unresolved", **det)
        else:
            fail("pending_to_unresolved", json.dumps(det, ensure_ascii=False))
    finally:
        c.close()


# ── T9: f13 회귀(종전 엔진과 값 동일) ───────────────────────────────────────
def t9_f13_regression(bars_path):
    print("\n[9] f13 회귀 — 종전 엔진(자정 정렬)과 값이 같은가")
    set_env(bars_path)
    cn = prep_state(os.path.join(TMP, "s_t9_new"))
    old_path = os.path.join(WS, "research", ".bak_p108_engine_pre_2lane_20261205.py")
    co = prep_state(os.path.join(TMP, "s_t9_old"))
    try:
        converge(cn, bars_path)
        spec = importlib.util.spec_from_file_location("p108_old", old_path)
        O = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(O)
        O.BARS_DB = E.Path(bars_path)
        O.MICRO_DB = E.Path("/nonexistent/micro.db")
        O.meta_set(co, "market_list", json.dumps(sorted(MARKETS)))
        O.meta_set(co, "market_list_at", time.time())
        O.meta_set(co, "last_full_load", "0")
        co.commit()
        O.build_samples(co, E.Path(bars_path), None, 10, rebuild=False,
                        budget_end=time.monotonic() + 600, hard_end=time.monotonic() + 606)
        a = {(r[0], int(r[1])): float(r[2]) for r in
             cn.execute("select symbol, bar_ts, f13 from p108_samples where f13 is not null")}
        b = {(r[0], int(r[1])): float(r[2]) for r in
             co.execute("select symbol, bar_ts, f13 from p108_samples where f13 is not null")}
        common = set(a) & set(b)
        worst = max((abs(a[k] - b[k]) for k in common), default=None)
        det = dict(new_rows=len(a), old_rows=len(b), common=len(common),
                   only_new=len(set(a) - set(b)), only_old=len(set(b) - set(a)), worst_f13=worst)
        if common and worst is not None and worst < 1e-6 and len(common) >= 0.95 * min(len(a), len(b)):
            ok("f13_regression", **det)
        else:
            fail("f13_regression", json.dumps(det, ensure_ascii=False))
    finally:
        cn.close()
        co.close()


# ── T10: maturity 불변식 ────────────────────────────────────────────────────
def t10_maturity_invariant(bars_path, frozen):
    print("\n[10] maturity 불변식 — 모든 표본이 120분 지평을 실제로 채웠는가")
    set_env(bars_path)
    c = prep_state(os.path.join(TMP, "s_t10"))
    try:
        converge(c, bars_path)
        mx = c.execute("select max(bar_ts) from p108_samples").fetchone()[0]
        bad_age = int(mx) > int(frozen - (E.HOLD + E.FWD_TAIL_MAX_MIN + 2) * 60)
        bad_cov = c.execute("select count(*) from p108_samples where cov120 < ?", (E.FWD_COV_MIN,)).fetchone()[0]
        bad_entry = c.execute("select count(*) from p108_samples where entry_ts < bar_ts+60").fetchone()[0]
        det = dict(max_bar_min_ago=round((frozen - int(mx)) / 60.0, 1), cov_below_min=bad_cov,
                   entry_before_bar=bad_entry)
        if not bad_age and bad_cov == 0 and bad_entry == 0:
            ok("maturity_invariant", **det)
        else:
            fail("maturity_invariant", json.dumps(det, ensure_ascii=False))
    finally:
        c.close()


def main():
    os.makedirs(TMP, exist_ok=True)
    frozen = int(time.time()) // 60 * 60 + 30     # 모든 시나리오의 공통 시계(격리 시험 전용)
    os.environ["P108_NOW_TS"] = str(frozen)
    bars = os.path.join(TMP, "upbit_1m.db")
    meta = build_bars_db(bars, n_bars=1500, end_ago_min=3)
    # late receipt 용 사본: 자정~현재 사이 40분 구간의 수신기록을 뺀다.
    now = int(time.time()) // 60 * 60
    win = (now - 200 * 60, now - 140 * 60)   # latest lane 이 보는 mature 후보 구간
    late_path = os.path.join(TMP, "upbit_1m_late.db")
    build_bars_db(late_path, n_bars=1500, end_ago_min=3, no_receipt_window=win)
    t1_lane_priority(bars)
    t2_multi_round_parity(bars)
    t3_budget_kill(bars)
    t4_crash_restart(bars)
    t5_late_receipt(late_path, bars, win)
    t6_kst_midnight(bars)
    t7_full_concurrent(bars)
    t8_pending_unresolved()
    t9_f13_regression(bars)
    t10_maturity_invariant(bars, frozen)
    res = dict(RESULT, n_checks=len(RESULT["checks"]), n_fails=len(RESULT["fails"]))
    with open(os.path.join(TMP, "test_result.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1, default=str)
    print("\n%s — %d checks, %d fails → %s" % (
        "PASS" if not res["n_fails"] else "FAIL", res["n_checks"], res["n_fails"],
        os.path.join(TMP, "test_result.json")))
    return 0 if not res["n_fails"] else 1


if __name__ == "__main__":
    sys.exit(main())
