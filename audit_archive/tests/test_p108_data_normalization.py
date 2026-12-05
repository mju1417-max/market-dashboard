#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P0 회귀시험 — P108 표본 적재의 **교착·중단·호가 결측** 세 결함을 고정한다.

왜 이 시험이 필요한가 (2026-12-01 P0 실측)
  1) **전 구간 훑기 커서 교착**: `full_cursor` 가 market_list 의 마지막 종목에 도달하면
     `rest = []` → 조기 반환. 그런데 그 반환이 `last_full_load` 를 갱신하지 않아 `full` 상태가
     영구 유지되고, 매 회차 0.04초 만에 표본 0행으로 끝났다(11-30 04:16Z 이후 32시간, 50+회차).
  2) **계획된 중단이 오류로 남음**: 예산 콜백이 원천 질의를 끊으면 `OperationalError: interrupted`
     로 묶음 전체를 잃었다. 지금은 종목 묶음 단위로 읽고, 중단은 `budget_stop` 으로 센다.
  3) **호가 피처 미부착**: 적재가 `hfidx=None` 으로 돌아 새 표본의 h0..h15 가 늘 비었고
     (hf_rows=0), 사후 소급은 예산에 잘려 158,716건 중 135,572건(85%)이 hf_ts=0 이었다.
     또 HF 창 밖 표본까지 0(확인된 결석)으로 써서 영원히 소급되지 않았다 — NULL 이어야 한다.

이 시험은 **합성 DB** 만 쓴다(운영 DB 는 읽기만). tmp/ 아래에 1분봉·수신기록·호가 DB 를 만들고
엔진의 `build_samples` 를 직접 돌려 위 세 가지를 고정한다. 미래 스냅숏 교란 대조로 look-ahead 0 도 본다.

실행: python3 research/tests/test_p108_data_normalization.py
종료 코드 0 = PASS, 1 = FAIL.
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "/workspace"
sys.path.insert(0, os.path.join(WS, "research"))
import p108_engine as E              # noqa: E402
import p108_hf_orderbook_feed as HFF  # noqa: E402

KST = timezone(timedelta(hours=9))
TMP = os.path.join(WS, "tmp", "p108_p0_test")
RESULT = {"test": "p108_data_normalization",
          "at": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), "checks": {}, "fails": []}


def ok(name, **detail):
    RESULT["checks"][name] = dict(status="PASS", **detail)
    bits = " ".join(f"{k}={v}" for k, v in detail.items() if not isinstance(v, (dict, list)))
    print(f"  [PASS] {name} {bits}")


def fail(name, msg):
    RESULT["fails"].append(f"{name}: {msg}")
    RESULT["checks"][name] = dict(status="FAIL", detail=str(msg)[:800])
    print(f"  [FAIL] {name}: {msg}")


# ── 합성 원천 DB ────────────────────────────────────────────────────────────
def build_bars_db(path, market="KRW-TST", n_bars=420, end_ago_min=10, receipt_delay_s=6):
    """1분봉 n개 + 수신기록. 봉 간격 60초, 결번 없음. 가격은 완만한 상승 + 잡음."""
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.execute("create table candles_1m(market text, ts_utc text, open real, high real, low real,"
              " close real, volume real, trade_price real, primary key(market, ts_utc))")
    c.execute("create table bar_receipts(market text, bar_ts integer, received_at integer,"
              " primary key(market, bar_ts))")
    end = int(time.time()) // 60 * 60 - end_ago_min * 60
    ts0 = end - (n_bars - 1) * 60
    rng = np.random.default_rng(7)
    px = 1000.0
    rows, recs = [], []
    for i in range(n_bars):
        ts = ts0 + i * 60
        px *= 1.0 + 0.0008 + float(rng.normal(0, 0.0009))
        o = px
        cl = px * (1.0 + float(rng.normal(0, 0.0006)))
        h = max(o, cl) * (1.0 + abs(float(rng.normal(0, 0.0004))))
        lo = min(o, cl) * (1.0 - abs(float(rng.normal(0, 0.0004))))
        vol = 10.0 + abs(float(rng.normal(0, 3.0)))
        rows.append((market, datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                     o, h, lo, cl, vol, cl * vol))
        recs.append((market, ts, ts + 60 + receipt_delay_s))
        px = cl
    c.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?)", rows)
    c.executemany("insert into bar_receipts values(?,?,?)", recs)
    c.commit()
    c.close()
    return dict(ts0=ts0, ts1=ts0 + (n_bars - 1) * 60, market=market)


def build_hf_db(path, market="KRW-TST", ts_from=None, ts_to=None, step=15, mid=1000.0,
                spike_after=None):
    """ob_hf 스냅숏(step 초 간격). `spike_after` 시각 이후는 값을 크게 틀어 미래 교란 대조에 쓴다."""
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.execute("""create table ob_hf (market text not null, ts integer not null, ob_ms integer,
        ask1 integer, bid1 integer, ask1_sz real, bid1_sz real, spread_bp10 integer,
        ask5_krw integer, bid5_krw integer, imb5_bp integer, imb_all_bp integer,
        primary key(market, ts)) without rowid""")
    c.execute("create table snaps(snap_ts integer primary key, n_rows integer, n_miss integer,"
              " recv_s real, http text, err text)")
    rows = []
    t = ts_from
    i = 0
    while t <= ts_to:
        m = mid * (1.30 if (spike_after is not None and t > spike_after) else 1.0)
        bid = int(m)
        ask = int(m * 1.0004)
        rows.append((market, t, (t - 3) * 1000, ask, bid, 1.0 + i % 5, 1.0 + i % 3,
                     int((ask - bid) / m * 1e4 * 10), 500000, 520000, 10400, 10150))
        t += step
        i += 1
    c.executemany("insert into ob_hf values(?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    c.commit()
    c.close()
    return len(rows)


def fresh_ledger(path):
    if os.path.exists(path):
        os.remove(path)
    return sqlite3.connect(path)


# ── 1) 전 구간 훑기 커서 교착 ───────────────────────────────────────────────
def test_full_cursor_deadlock(ledger_path, bars_path):
    print("\n[1] full_cursor 교착 — 마지막 종목 뒤 회차가 주기를 닫는가")
    c = fresh_ledger(ledger_path)
    try:
        c.executescript(E.SCHEMA)
        # market_list 는 이미 끝까지 훑인 상태를 재현: 커서가 마지막 종목과 같다.
        E.meta_set(c, "market_list", json.dumps(["KRW-AAA", "KRW-ZRX"]))
        E.meta_set(c, "market_list_at", time.time())
        E.meta_set(c, "full_cursor", "KRW-ZRX")
        E.meta_set(c, "last_full_load", "0")      # 24시간 넘게 지난 상태
        c.commit()
        before = float(E.meta_get(c, "last_full_load", 0) or 0)
        # 2-lane(2026-12-05): full 주기는 backfill lane 의 독립 frontier 가 닫는다. 한 회차에
        #   종목당 1청크(2일)만 내려가므로 창(10일)을 닫으려면 여러 회차가 필요하다.
        st = None
        for _ in range(12):
            st = E.build_samples(c, E.Path(bars_path), None, 10, rebuild=False,
                                 budget_end=time.monotonic() + 20.0, hfidx=None)
            if st.get("full_cycle_done"):
                break
        after = float(E.meta_get(c, "last_full_load", 0) or 0)
        cur = E.meta_get(c, "full_cursor", "")
        n = c.execute("select count(*) from p108_samples").fetchone()[0]
        if st.get("full_cycle_done") and after > before and cur == "":
            ok("full_cursor_deadlock", full_cycle_done=True, last_full_load_advanced=round(after - before, 1),
               cursor_after=repr(cur), samples=0)
        else:
            fail("full_cursor_deadlock",
                 f"full_cycle_done={st.get('full_cycle_done')} last_full_load {before}->{after} cursor={cur!r} samples={n}")
    finally:
        c.close()


# ── 2) 예산 중단은 오류가 아니라 부분 진척 ──────────────────────────────────
def test_budget_stop_partial(bars_path):
    print("\n[2] 예산 중단 — 질의를 끊지 않고 묶음 사이에서 멈추는가")
    # budget_end 를 이미 지난 값으로 주면 첫 묶음 전에 멈춘다(질의 실행 없음).
    c = fresh_ledger(bars_path + ".ledger")
    try:
        c.executescript(E.SCHEMA)
        E.meta_set(c, "market_list", json.dumps(["KRW-TST"]))
        E.meta_set(c, "market_list_at", time.time())
        c.commit()
        conn_bars = sqlite3.connect(bars_path)
        t0 = time.monotonic()
        bars, rec, hit, _done = E._read_bars_chunked(conn_bars, ["KRW-TST"], "2020-01-01T00:00:00",
                                                    int(time.time()) - 64 * 86400,
                                                    budget_end=time.monotonic() - 1.0)
        conn_bars.close()
        sec = round(time.monotonic() - t0, 3)
        # 정상 예산이면 읽는다(인덱스 경로).
        conn_bars = sqlite3.connect(bars_path)
        bars2, rec2, hit2, _done2 = E._read_bars_chunked(conn_bars, ["KRW-TST"], "2020-01-01T00:00:00",
                                                       int(time.time()) - 64 * 86400)
        conn_bars.close()
        if hit and len(bars) == 0 and not hit2 and len(bars2) > 0:
            ok("budget_stop_partial", hit_empty=True, rows_normal=len(bars2), sec=sec)
        else:
            fail("budget_stop_partial", f"hit={hit} rows={len(bars)} hit2={hit2} rows2={len(bars2)}")
    finally:
        c.close()
        try:
            os.remove(bars_path + ".ledger")
        except Exception:
            pass


# ── 3) 적재 시점 호가 피처 부착 + 창 밖은 NULL ───────────────────────────────
def test_hf_attached_at_ingest(bars_path, hf_path, ledger_path):
    print("\n[3] 호가 피처 — 적재와 동시에 붙고, 창 밖은 0 이 아니라 NULL 인가")
    b = build_bars_db(bars_path)
    # HF 창: 봉 구간의 **중간**부터 지금까지. 앞 절반 표본은 창 밖(NULL)이어야 한다.
    hf_from = b["ts1"] - 200 * 60     # 최근 3.5시간만 덮는다 → 4시간 창의 앞쪽 표본은 NULL
    n_snap = build_hf_db(hf_path, ts_from=hf_from, ts_to=int(time.time()))
    c = fresh_ledger(ledger_path)
    try:
        c.executescript(E.SCHEMA)
        E.meta_set(c, "market_list", json.dumps([b["market"]]))
        E.meta_set(c, "market_list_at", time.time())
        c.commit()
        frame, meta = HFF.load_hf_frame(lookback_s=7 * 86400, db=E.Path(hf_path))
        if frame is None:
            fail("hf_attached_at_ingest", f"HF 프레임 없음 {meta}")
            return
        hfidx = HFF.HFIndex(frame)
        st = E.build_samples(c, E.Path(bars_path), None, 10, rebuild=False,
                             budget_end=time.monotonic() + 60.0, hfidx=hfidx)
        new = st.get("new") or 0
        nulls, zeros, used = c.execute(
            "select sum(hf_ts is null), sum(hf_ts=0), sum(hf_ts>0) from p108_samples").fetchone()
        hf_rows = st.get("hf_rows") or 0
        # h0..h15 중 실제 값이 있는 행
        filled = c.execute("select count(*) from p108_samples where h0 is not null").fetchone()[0]
        if new > 0 and used and used > 0 and hf_rows > 0 and filled >= used - 3 and nulls and nulls > 0:
            ok("hf_attached_at_ingest", new=new, hf_rows=hf_rows, hf_ts_used=used,
               hf_ts_null_outside_window=nulls, hf_ts_zero_absent=zeros or 0, h0_filled=filled,
               snaps=n_snap)
        else:
            fail("hf_attached_at_ingest",
                 f"new={new} hf_rows={hf_rows} used={used} null={nulls} zero={zeros} filled={filled}")
        # 3-b 미래 스냅숏 교란 대조(look-ahead 0)
        cut = hf_from + 60 * 60
        build_hf_db(hf_path + ".spike", ts_from=hf_from, ts_to=int(time.time()), spike_after=cut)
        f2, m2 = HFF.load_hf_frame(lookback_s=7 * 86400, db=E.Path(hf_path + ".spike"))
        idx2 = HFF.HFIndex(f2)
        c2 = fresh_ledger(ledger_path + "2")
        try:
            c2.executescript(E.SCHEMA)
            E.meta_set(c2, "market_list", json.dumps([b["market"]]))
            E.meta_set(c2, "market_list_at", time.time())
            c2.commit()
            E.build_samples(c2, E.Path(bars_path), None, 10, rebuild=False,
                            budget_end=time.monotonic() + 60.0, hfidx=idx2)
            cols = ",".join(f"h{i}" for i in range(len(HFF.FHF)))
            q = f"select bar_ts, {cols}, hf_ts from p108_samples where hf_ts is not null and hf_ts>0 and bar_ts<?"
            r1 = c.execute(q, (cut,)).fetchall()
            r2 = c2.execute(q, (cut,)).fetchall()
            same = len(r1) == len(r2) and all(
                tuple(None if x is None else round(float(x), 9) for x in a[1:-1]) ==
                tuple(None if y is None else round(float(y), 9) for y in bb[1:-1])
                for a, bb in zip(r1, r2))
            same_ts = [a[-1] for a in r1] == [bb[-1] for bb in r2]
            if r1 and same and same_ts:
                ok("hf_no_lookahead", rows=len(r1), identical_before_cut=True)
            else:
                fail("hf_no_lookahead", f"rows={len(r1)}/{len(r2)} same={same} same_ts={same_ts}")
        finally:
            c2.close()
            try:
                c2.execute("select 1")
            except Exception:
                pass
            for p in (ledger_path + "2", hf_path + ".spike"):
                if os.path.exists(p):
                    os.remove(p)
    finally:
        c.close()


# ── 4) 중단이 오류 문자열로 남지 않는가(정적 검사) ──────────────────────────
def test_interrupt_not_error():
    print("\n[4] 중단 표기 — 계획된 중단이 error 로 보고되지 않는가")
    import inspect
    src = (inspect.getsource(E.build_samples) + inspect.getsource(E._run_lane_latest)
           + inspect.getsource(E._run_lane_backfill) + inspect.getsource(E._ingest_market)
           + inspect.getsource(E._read_bars_chunked))
    checks = {
        "hard_deadline_only": "hard_end - 2.0" in src,
        "soft_budget_between_chunks": "budget_end is not None and time.monotonic() > budget_end" in src,
        "interrupt_becomes_budget_stop": "if \"interrupt\" not in str(exc).lower()" in src,
        "hf_ts_null_outside_window": "hf_covered" in src,
        "no_whole_chunk_loss": "bars_parts" in src,
    }
    if all(checks.values()):
        ok("interrupt_not_error", **checks)
    else:
        fail("interrupt_not_error", checks)


def main():
    os.makedirs(TMP, exist_ok=True)
    bars = os.path.join(TMP, "upbit_1m_test.db")
    hf = os.path.join(TMP, "ob_hf_test.db")
    led = os.path.join(TMP, "p108_engine_test.db")
    build_bars_db(bars)          # 1·2번 시험이 같은 합성 DB 를 쓴다(3번은 다시 만든다)

    t0 = time.monotonic()
    test_full_cursor_deadlock(led, bars)
    test_budget_stop_partial(bars)
    test_hf_attached_at_ingest(bars, hf, led)
    test_interrupt_not_error()
    RESULT["sec"] = round(time.monotonic() - t0, 2)
    RESULT["ok"] = not RESULT["fails"]
    out = os.path.join(TMP, "test_result.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(RESULT, f, ensure_ascii=False, indent=1)
    print(f"\n{'PASS' if RESULT['ok'] else 'FAIL'} — {len(RESULT['checks'])} checks, "
          f"{len(RESULT['fails'])} fails, {RESULT['sec']}s → {out}")
    return 0 if RESULT["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
