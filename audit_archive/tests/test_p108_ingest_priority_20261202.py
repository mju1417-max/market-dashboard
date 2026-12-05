#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P108 회귀시험 — **신규 표본 적재 정지**(2026-12-01 23:32 ~ 12-02 17:26, 0행) 재발 방지.

무엇이 고장이었나 (12-02 17:35 실측)
  회차 예산 14초 중 적재 몫은 `t_start + budget*0.5 = 7초`였는데, 그보다 먼저 돌던
  **15초 호가 색인**이 `upbit_ob_hf.db`(928,382행·68MB, WITHOUT ROWID PK(market,ts))를
  `where ts >= ?` 로 **전 테이블 스캔**하며 9.7~16.2초를 썼다(진단용 min/max 질의까지 두 번 스캔).
  → 적재는 진입 즉시 예산 초과(`budget_hit`)로 `bars.empty` → `new=0`. 회차는 계속 돌며
  같은 10일 창만 재평가했다(12-02 11:26·15:41·16:26·17:11·17:25 등).

이 시험이 고정하는 것
  T1  HF 읽기 — `markets`/`ts_from`/`ts_to` 로 좁힌 읽기가 전 구간 읽기와 **비트 단위로 같다**
      (PK 구간 검색 경로가 값을 바꾸지 않는다).
  T2  `attach_hf` — NULL 표본만 채우고, 값이 적재 시 인라인(`HFIndex.asof`)과 같다.
      남의 종목·범위는 읽지 않는다(`hf_target_spec`).
  T3  **느린 HF 가 적재를 죽이지 않는다** — HF 읽기가 4초 걸리는 회차에서도 적재는 HF 보다
      먼저 끝나 `new>0` 이고, 평가 단계(창 선택)까지 간다. (종전 순서면 `new=0`.)

전부 tmp/ 아래 **합성 DB** 만 쓴다. 운영 DB 는 mode=ro 로도 열지 않는다.
실행: python3 research/tests/test_p108_ingest_priority_20261202.py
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
TMP = os.path.join(WS, "tmp", "p108_ingest_priority_test")
ALL_MK = ("KRW-TST", "KRW-AAA", "KRW-BBB", "KRW-CCC", "KRW-DDD", "KRW-EEE")
RESULT = {"test": "p108_ingest_priority", "at": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
          "checks": {}, "fails": []}


def ok(name, **detail):
    RESULT["checks"][name] = dict(status="PASS", **detail)
    bits = " ".join(f"{k}={v}" for k, v in detail.items() if not isinstance(v, (dict, list)))
    print(f"  [PASS] {name} {bits}")


def fail(name, msg):
    RESULT["fails"].append(f"{name}: {msg}")
    RESULT["checks"][name] = dict(status="FAIL", detail=str(msg)[:800])
    print(f"  [FAIL] {name}: {msg}")


# ── 합성 원천 ────────────────────────────────────────────────────────────────
def build_bars_db(path, markets=("KRW-TST",), n_bars=420, end_ago_min=10, receipt_delay_s=6):
    if os.path.exists(path):
        os.remove(path)
    c = sqlite3.connect(path)
    c.execute("create table candles_1m(market text, ts_utc text, open real, high real, low real,"
              " close real, volume real, trade_price real, primary key(market, ts_utc))")
    c.execute("create table bar_receipts(market text, bar_ts integer, received_at integer,"
              " primary key(market, bar_ts))")
    end = int(time.time()) // 60 * 60 - end_ago_min * 60
    ts0 = end - (n_bars - 1) * 60
    rows, recs = [], []
    for mi, mk in enumerate(markets):
        rng = np.random.default_rng(7 + mi)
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
            recs.append((mk, ts, ts + 60 + receipt_delay_s))
            px = cl
    c.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?)", rows)
    c.executemany("insert into bar_receipts values(?,?,?)", recs)
    c.commit()
    c.close()
    return dict(ts0=ts0, ts1=ts0 + (n_bars - 1) * 60, n_bars=n_bars)


def build_hf_db(path, markets=("KRW-TST",), ts_from=None, ts_to=None, step=15, mids=None):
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
    for mi, mk in enumerate(markets):
        mid = float((mids or {}).get(mk, 1000.0 + 100.0 * mi))
        t = ts_from
        i = 0
        while t <= ts_to:
            m = mid * (1.0 + 0.00002 * i)
            bid = int(m)
            ask = int(m * 1.0004)
            rows.append((mk, t, (t - 3) * 1000, ask, bid, 1.0 + i % 5, 1.0 + i % 3,
                         int((ask - bid) / m * 1e4 * 10), 500000, 520000, 10400, 10150))
            t += step
            i += 1
    c.executemany("insert into ob_hf values(?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    c.commit()
    c.close()
    return len(rows)


def prepare_state(state_dir):
    if os.path.exists(state_dir):
        shutil.rmtree(state_dir)
    os.makedirs(state_dir)
    c = sqlite3.connect(os.path.join(state_dir, "p108_engine.db"))
    c.executescript(E.SCHEMA)
    c.commit()
    return c


# ── T1: 좁힌 HF 읽기 == 전 구간 읽기 ─────────────────────────────────────────
def test_filtered_read_equals_full(hf_path):
    print("\n[1] HF 좁힌 읽기 — 종목·시각 필터가 값을 바꾸지 않는가")
    frame, meta = HFF.load_hf_frame(lookback_s=None, db=HFF.Path(hf_path), keep_raw=True,
                                    deadline=time.monotonic() + 20)
    if frame is None:
        return fail("hf_filter_equals_full", f"full read failed: {meta}")
    lo, hi = int(frame.ts.min()), int(frame.ts.max())
    mks = sorted(frame.market.unique())[:2]
    mid = int((lo + hi) / 2)
    part, meta2 = HFF.load_hf_frame(lookback_s=None, db=HFF.Path(hf_path), keep_raw=True,
                                    markets=mks, ts_from=lo, ts_to=mid, diag=False,
                                    deadline=time.monotonic() + 10)
    if part is None:
        return fail("hf_filter_equals_full", f"filtered read failed: {meta2}")
    a = frame[frame.market.isin(mks) & (frame.ts >= lo) & (frame.ts <= mid)]
    a = a.sort_values(["market", "ts"]).reset_index(drop=True)
    b = part.sort_values(["market", "ts"]).reset_index(drop=True)
    cols = ["market", "ts"] + HFF.FHF
    same_shape = len(a) == len(b) and len(b) > 0
    same_ts = same_shape and bool((a.ts.values == b.ts.values).all())
    maxdiff = 0.0
    if same_shape:
        maxdiff = float(np.nanmax(np.abs(a[cols].select_dtypes("number").values
                                      - b[cols].select_dtypes("number").values)))
    only_asked = set(b.market.unique()) == set(mks)
    if same_shape and same_ts and maxdiff == 0.0 and only_asked:
        ok("hf_filter_equals_full", rows=int(len(b)), markets=len(mks), max_abs_diff=maxdiff,
           only_requested_markets=only_asked, filtered=meta2.get("filtered"))
    else:
        fail("hf_filter_equals_full", f"rows {len(a)}/{len(b)} ts_equal={same_ts} "
                                      f"maxdiff={maxdiff} markets={sorted(set(b.market.unique()))}")


# ── T2: attach_hf 는 NULL 만, 인라인과 같은 값으로 ───────────────────────────
def test_attach_matches_inline(bars_path, hf_path, state_dir, bars_meta):
    print("\n[2] attach_hf — NULL 표본만 채우고 값이 인라인 부착과 같은가")
    old_env = os.environ.get("P108_HF_DB")
    os.environ["P108_HF_DB"] = hf_path
    c = prepare_state(state_dir)
    try:
        E.meta_set(c, "market_list", json.dumps(sorted(ALL_MK)))
        E.meta_set(c, "market_list_at", time.time())
        c.commit()
        frame, _ = HFF.load_hf_frame(lookback_s=None, db=HFF.Path(hf_path), keep_raw=True,
                                     deadline=time.monotonic() + 20)
        idx = HFF.HFIndex(frame)
        # ① 인라인 부착: HF 색인을 들고 적재
        st_inline = E.build_samples(c, E.Path(bars_path), None, 10, rebuild=False,
                                    budget_end=time.monotonic() + 30.0, hfidx=idx)
        inline = c.execute("select bar_ts, hf_ts, h0, h15 from p108_samples where hf_ts is not null"
                           " and hf_ts>0 order by bar_ts").fetchall()
        n_inline = len(inline)
        # ② 같은 데이터를 HF 없이 적재한 뒤 attach_hf 로 붙인다
        c.execute("delete from p108_samples")
        c.execute("delete from p108_ckpt")
        # 2-lane(2026-12-05): frontier 는 p108_scan / p108_backfill 이다. 표본을 비우면 함께 비워야
        #   같은 표본을 다시 만든다(`--rebuild` 는 이 셋을 모두 지운다).
        c.execute("delete from p108_scan")
        c.execute("delete from p108_backfill")
        E.meta_set(c, "last_full_load", "0")
        E.meta_set(c, "full_cursor", "")
        c.commit()
        st_plain = E.build_samples(c, E.Path(bars_path), None, 10, rebuild=False,
                                   budget_end=time.monotonic() + 30.0, hfidx=None)
        null_before = c.execute("select count(*) from p108_samples where hf_ts is null").fetchone()[0]
        spec = E.hf_target_spec(c, limit=50000)
        out = E.attach_hf(c, deadline=time.monotonic() + 20.0, limit=50000)
        after = {int(r[0]): r for r in c.execute(
            "select bar_ts, hf_ts, h0, h15 from p108_samples where hf_ts is not null and hf_ts>0")}
        # 2-lane(2026-12-05): 인라인 부착은 latest lane 표본에만 일어난다(backfill 은 hfidx=None 으로
        #   적재하고 ②-b `attach_hf` 가 채운다). 비교는 **인라인으로 붙은 바로 그 봉들**의 값이
        #   사후 소급과 같은지로 한다.
        same = all(int(a[0]) in after and int(a[1]) == int(after[int(a[0])][1])
                   and abs(float(a[2]) - float(after[int(a[0])][2])) < 1e-12
                   and abs(float(a[3]) - float(after[int(a[0])][3])) < 1e-12
                   for a in inline)
        asked_mk = set(spec[0]) if spec else set()
        if (same and n_inline > 0 and abs(int(null_before) - int(st_plain["new"])) <= 5
                and asked_mk == set(ALL_MK)):
            ok("attach_hf_matches_inline", inline=int(n_inline), attached=int(out.get("attached", 0)),
               null_before=int(null_before), read_rows=out.get("read_rows"),
               span_s=out.get("span_s"), markets=len(asked_mk))
        else:
            fail("attach_hf_matches_inline",
                 f"inline={n_inline} after={len(after)} same={same} null_before={null_before} "
                 f"new={st_plain['new']} attach={out}")
    finally:
        c.close()
        if old_env is None:
            os.environ.pop("P108_HF_DB", None)
        else:
            os.environ["P108_HF_DB"] = old_env


# ── T3: 느린 HF 가 적재를 죽이지 않는다 ─────────────────────────────────────
def test_slow_hf_does_not_starve_ingest(bars_path, hf_path, state_dir):
    print("\n[3] 느린 HF — 적재가 먼저 끝나고 평가까지 가는가 (넓은 HF 읽기는 아예 없다)")
    c = prepare_state(state_dir)
    order = []
    orig_build = E.build_samples
    orig_load = E.HFF.load_hf_frame
    SLOW = 4.0

    def build_wrap(*a, **k):
        order.append("ingest")
        return orig_build(*a, **k)

    def load_wrap(*a, **k):
        # 종목 필터 없는 **전 테이블 스캔**(종전 경로)은 차가운 캐시에서 9.7~16.2초였다 → 4초로 축약.
        if not k.get("markets"):
            order.append("hf-wide")
            time.sleep(SLOW)
        else:
            order.append("hf-target")
        return orig_load(*a, **k)

    E.build_samples = build_wrap
    E.HFF.load_hf_frame = load_wrap
    E.BARS_DB = E.Path(bars_path)
    E.MICRO_DB = E.Path(os.path.join(TMP, "no_micro.db"))
    old_env = os.environ.get("P108_HF_DB")
    os.environ["P108_HF_DB"] = hf_path
    try:
        E.meta_set(c, "market_list", json.dumps(["KRW-TST"]))
        E.meta_set(c, "market_list_at", time.time())
        c.commit()
        t0 = time.monotonic()
        st = E.run_round(c, budget=14, batch=8, batches=1, rebuild_days=10, quiet=True,
                         hard_end=t0 + 14.0)
        wall = round(time.monotonic() - t0, 2)
        new = int((st.get("ingest") or {}).get("new") or 0)
        fam = (st.get("families") or {}).get("m1") or {}
        okk = bool(st.get("ok")) and new > 0 and order and order[0] == "ingest" \
            and "hf-wide" not in order and st["phases"].get("hf_index") == 0.0 \
            and (bool(st.get("window")) or bool(fam))
        detail = dict(new=new, order_=order[:5], wall_s=wall, window=bool(st.get("window")),
                      m1=str(fam.get("status")), tested=st.get("tested"),
                      hf_attach=st.get("hf_attach"),
                      phases={k: st["phases"].get(k) for k in ("micro", "ingest", "hf_attach", "window_load")})
        if okk:
            ok("slow_hf_keeps_ingest", **detail)
        else:
            fail("slow_hf_keeps_ingest", json.dumps(detail, ensure_ascii=False)[:700])
    finally:
        E.build_samples = orig_build
        E.HFF.load_hf_frame = orig_load
        if old_env is None:
            os.environ.pop("P108_HF_DB", None)
        else:
            os.environ["P108_HF_DB"] = old_env
        c.close()


# ── T4: 적재 예산은 '적재 시작 시점'부터 ────────────────────────────────────
def test_ingest_budget_is_relative(bars_path, state_dir):
    print("\n[4] 적재 예산 — 앞 단계가 예산을 먹어도 적재 몫이 남는가")
    c = prepare_state(state_dir)
    try:
        E.meta_set(c, "market_list", json.dumps(["KRW-TST"]))
        E.meta_set(c, "market_list_at", time.time())
        c.commit()
        # 적재가 이미 지나버린 마감(t_start 기준)으로 불려도, 새 코드는 상대 마감을 준다.
        st = E.build_samples(c, E.Path(bars_path), None, 10, rebuild=False,
                             budget_end=time.monotonic() - 5.0)      # 전부 지난 마감
        empty = int(st.get("new") or 0) == 0 and bool(st.get("budget_hit"))
        c.execute("delete from p108_samples")
        c.execute("delete from p108_ckpt")
        c.commit()
        st2 = E.build_samples(c, E.Path(bars_path), None, 10, rebuild=False,
                              budget_end=time.monotonic() + 8.0)
        got = int(st2.get("new") or 0)
        if empty and got > 0:
            ok("ingest_budget_relative", past_deadline_new=0, fresh_deadline_new=got)
        else:
            fail("ingest_budget_relative", f"empty={empty} got={got}")
    finally:
        c.close()


def main():
    os.makedirs(TMP, exist_ok=True)
    bars_path = os.path.join(TMP, "upbit_1m.db")
    hf_path = os.path.join(TMP, "upbit_ob_hf.db")
    bars = build_bars_db(bars_path, markets=ALL_MK, n_bars=900, end_ago_min=10)
    build_hf_db(hf_path, markets=ALL_MK,
                ts_from=bars["ts0"] - 3600, ts_to=bars["ts1"] + 600, step=15,
                mids={mk: 1000.0 + 100.0 * i for i, mk in enumerate(ALL_MK)})
    test_filtered_read_equals_full(hf_path)
    test_attach_matches_inline(bars_path, hf_path, os.path.join(TMP, "state_attach"), bars)
    test_slow_hf_does_not_starve_ingest(bars_path, hf_path, os.path.join(TMP, "state_slow"))
    test_ingest_budget_is_relative(bars_path, os.path.join(TMP, "state_budget"))
    res = dict(RESULT, fails=RESULT["fails"], n_checks=len(RESULT["checks"]),
               n_fails=len(RESULT["fails"]))
    with open(os.path.join(TMP, "test_result.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1, default=str)
    print("\n%s — %d checks, %d fails → %s" % (
        "PASS" if not res["n_fails"] else "FAIL", res["n_checks"], res["n_fails"],
        os.path.join(TMP, "test_result.json")))
    return 0 if not res["n_fails"] else 1


if __name__ == "__main__":
    sys.exit(main())
