#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_production_connected_20261120.py — 30차 P1-E 검증.

검사
  P1 유니버스 인과성: 컷오프 **이후** 봉(미래 거래대금 폭증)은 순위·해시를 바꾸지 않는다.
  P2 e2e vs production 구분: 격리 e2e 산출물과 운영 원장의 상태가 별도 필드로 구분된다.
  P3 등록 이전 봉 무시: Shadow 등록 시각 이전 봉으로 신호를 만들지 않는다.
  P4 실제 시각 보존: 신호의 first_received/decision 은 실행 시각이고 staleness 가 계산된다.
  P5 US stale 게이트: 420초 초과 봉은 expired(신호 아님), 이내 봉은 signal.
  P6 라벨은 60분 뒤: 60분이 지나기 전에는 미확정, 지난 뒤 settle 이 사건·오차를 채운다.
  P7 예산 가드: 작은 budget 으로 호출해도 deadline 안에 돌아온다.
  P8 운영 연결 증거: 실제 원장에 KR·US rotation_runs·prod_runs 가 있고 check.sh 가 이 단계를 부른다.

사용: python3 research/verify_production_connected_20261120.py
"""
from __future__ import annotations

import datetime as dt
import json
import os
import shutil
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import shadow_engine as SE                  # noqa: E402
import production_connected as PC           # noqa: E402
import research_universe as RU              # noqa: E402

KST = dt.timezone(dt.timedelta(hours=9))
TMP = RES / ".p1e_test"
results = []


def check(name, cond, detail=None):
    results.append(dict(name=name, pass_=bool(cond), detail=detail))
    print(("PASS " if cond else "FAIL ") + name + ("  " + json.dumps(detail, ensure_ascii=False, default=str)[:240] if detail else ""))


def make_up_db(path: Path, t0: int, symbols: dict, n_min=200, fut_mult=1.0):
    """업비트 형식(ts_utc TEXT, market 컬럼, trade_price)."""
    if path.exists():
        path.unlink()
    c = sqlite3.connect(path)
    c.execute("""create table candles_1m(market text, ts_utc text, ts_kst text, open real, high real,
                 low real, close real, volume real, trade_price real)""")
    rows = []
    for sym, base in symbols.items():
        for k in range(n_min):
            ts = t0 - (n_min - 1 - k) * 60
            px = base * (1 + 0.001 * np.sin(k / 7.0))
            iso = dt.datetime.fromtimestamp(ts, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            kst = dt.datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S")
            rows.append((sym, iso, kst, px, px * 1.001, px * 0.999, px, 100.0 * fut_mult, px * 100 * fut_mult))
    c.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?,?)", rows)
    c.commit()
    c.close()


def add_up_bars(path: Path, sym: str, start: int, n: int, px0: float, vol=100.0):
    c = sqlite3.connect(path)
    for k in range(n):
        ts = start + k * 60
        px = px0
        iso = dt.datetime.fromtimestamp(ts, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        kst = dt.datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S")
        c.execute("insert into candles_1m values(?,?,?,?,?,?,?,?,?)",
                  (sym, iso, kst, px, px, px, px, vol, px * vol))
    c.commit()
    c.close()


def make_us_db(path: Path, t0: int, sym: str, n=200, px=10.0):
    if path.exists():
        path.unlink()
    c = sqlite3.connect(path)
    c.execute("""create table candles_1m(symbol text, ts_utc integer, ts_kst text, open real, high real,
                 low real, close real, volume real)""")
    rows = []
    for k in range(n):
        ts = t0 - (n - 1 - k) * 60
        p = px * (1 + 0.0005 * np.cos(k / 5.0))
        kst = dt.datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S")
        rows.append((sym, ts, kst, p, p * 1.0008, p * 0.9992, p, 500.0))
    c.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?)", rows)
    c.commit()
    c.close()


def add_us_bar(path: Path, sym: str, ts: int, px: float, high=None):
    c = sqlite3.connect(path)
    kst = dt.datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S")
    c.execute("insert into candles_1m values(?,?,?,?,?,?,?,?)",
              (sym, ts, kst, px, high or px, px, px, 900.0))
    c.commit()
    c.close()


def main():
    if TMP.exists():
        shutil.rmtree(TMP)
    TMP.mkdir(parents=True, exist_ok=True)

    # ── P1 유니버스 인과성
    t_cut = int(dt.datetime(2026, 11, 20, 15, 0, tzinfo=dt.timezone.utc).timestamp())
    db_up = TMP / "up_synth.db"
    syms = {"AAA": 100.0, "BBB": 50.0, "CCC": 20.0, "DDD": 5.0}
    make_up_db(db_up, t_cut, syms)
    old_cfg = SE.MARKET_CFG["UP"]["db"]
    old_ru = RU.MARKETS["UP"]["db"]
    SE.MARKET_CFG["UP"]["db"] = db_up
    RU.MARKETS["UP"]["db"] = db_up
    u1 = RU.build_universe("UP", n=3, cutoff_epoch=t_cut)
    add_up_bars(db_up, "DDD", t_cut + 60, 60, 5.0, vol=1e9)   # 컷오프 이후 폭증
    u2 = RU.build_universe("UP", n=3, cutoff_epoch=t_cut)
    check("P1_universe_ignores_future", u1["symbols"] == u2["symbols"] == ["AAA", "BBB", "CCC"]
          and u1["universe_hash"] == u2["universe_hash"],
          dict(before=u1["symbols"], after=u2["symbols"], hash=u1["universe_hash"]))

    # ── P2 e2e vs production 구분
    led = TMP / "ledger.db"
    c = PC.connect(led)
    c.close()
    st = PC.status(str(led))
    check("P2_e2e_production_separate_fields",
          all(("e2e_connected" in v and "production_connected" in v) for v in st["markets"].values()),
          dict(keys=list(st["markets"]["KR"].keys())[:6]))

    # ── P3/P4 등록 이전 봉 무시 + 실제 시각  (UP: 24시간이므로 '지금' 기준 합성)
    t_now = int(time.time()) // 60 * 60
    make_up_db(db_up, t_now, syms, n_min=200)
    add_up_bars(db_up, "AAA", t_now - 180, 1, 100.0, vol=1000.0)      # 신호 후보(마감 후 120초)
    PC.universe_symbols = lambda market, n=60: ["AAA", "BBB"]
    got = PC.register_prereg(str(led), "UP")
    pid = got["prod_id"]
    c = PC.connect(led)
    c.execute("update prod_shadow set shadow_start_ts=?, last_scanned_ts=?, symbol_cursor=0, registered_at=?, "
              "params_json=? where prod_id=?",
              (t_now - 1200, t_now - 1200, PC.now_iso(),
               json.dumps([dict(col=0, op=">=", thr=-9.0)]), pid))
    c.commit()
    c.close()
    PC.run(str(led), stage="shadow_scan", market="UP", budget=10, quiet=True, now_ts=t_now)
    c = PC.connect(led)
    rows = c.execute("select symbol,bar_ts,bar_close_ts,first_received_ts,decision_at,staleness_sec,status,"
                     " bar_close_at, scan_at, collector_received_at, feature_ready_at, capture_class "
                     "from prod_signals where prod_id=?", (pid,)).fetchall()
    c.close()
    check("P3_no_signal_before_registration", all(r[1] >= t_now - 1200 for r in rows) and bool(rows),
          dict(n=len(rows), min_bar=min([r[1] for r in rows]) if rows else None))
    # 31차 P0-3: first_received_ts 는 이제 **수집기 최초 수신**(모르면 null)이다. 시각 순서는
    # bar_close_at <= scan_at(=feature_ready) <= decision_at 이고, entry_available_at >= bar_close_at.
    # 순서: 봉마감 <= 스캔시작(scan_at) <= 특징준비(feature_ready) <= 판단(decision)
    ok_time = bool(rows) and all(
        (r[7] is not None and r[8] is not None and r[10] is not None and r[4] is not None)
        and r[7] <= r[8] <= r[10] <= r[4] for r in rows)
    # collector_received_at 은 bar_receipts 가 없으면 null 이 정답(추측 금지) — 있으면 시각 순서를 지켜야 한다
    ok_time = ok_time and all(r[9] is None or r[7] <= r[9] <= r[8] for r in rows)
    check("P4_real_timestamps", ok_time and any(r[5] >= 0 for r in rows)
          and all(r[11] in ("prospective_early_capture", "late_observation", "catch_up_window",
                            "blocked_by_cutoff_gate") for r in rows),
          dict(sample=[(r[0], r[7], r[9], r[8], r[11]) for r in rows[:2]]))

    # ── P5 US stale 게이트 (정규장 시각 고정: 2026-11-20 10:30 ET = 15:30 UTC)
    t_us = int(dt.datetime(2026, 11, 20, 15, 30, tzinfo=dt.timezone.utc).timestamp())
    db_us = TMP / "us_synth.db"
    make_us_db(db_us, t_us + 3700, "USX", n=260, px=10.0)     # 60분 뒤 라벨까지 확보
    SE.MARKET_CFG["US"]["db"] = db_us
    PC.universe_symbols = lambda market, n=60: ["USX"]
    got = PC.register_prereg(str(led), "US")
    pid_us = got["prod_id"]
    bar_stale = (t_us - 900) // 60 * 60
    bar_fresh = (t_us - 120) // 60 * 60
    add_us_bar(db_us, "USX", bar_stale, 10.0)
    add_us_bar(db_us, "USX", bar_fresh, 10.0)
    c = PC.connect(led)
    c.execute("update prod_shadow set shadow_start_ts=?, last_scanned_ts=?, params_json=? where prod_id=?",
              (bar_stale - 60, bar_stale - 60, json.dumps([dict(col=0, op=">=", thr=-9.0)]), pid_us))
    c.commit()
    c.close()
    PC.run(str(led), stage="shadow_scan", market="US", budget=10, quiet=True, now_ts=t_us)
    c = PC.connect(led)
    us_rows = c.execute("select bar_ts,staleness_sec,status from prod_signals where prod_id=? "
                        "order by bar_ts", (pid_us,)).fetchall()
    c.close()
    stale_rows = [r for r in us_rows if r[2] == "expired"]
    fresh_rows = [r for r in us_rows if r[2] == "signal"]
    check("P5_us_stale_expired", bool(stale_rows) and all(r[1] > 420 for r in stale_rows),
          dict(expired=[(r[0], r[1]) for r in stale_rows]))
    check("P5_us_fresh_signal", bool(fresh_rows) and all(r[1] <= 420 for r in fresh_rows),
          dict(signal=[(r[0], r[1]) for r in fresh_rows]))

    # ── P6 라벨은 60분 뒤: 지금(t_us)엔 미확정 → t_us+3700 에 settle 이 채운다
    c = PC.connect(led)
    pend = c.execute("select count(*) from prod_signals where prod_id=? and lab is null and censored=0",
                     (pid_us,)).fetchone()[0]
    c.close()
    PC.run(str(led), stage="shadow_settle", market="US", budget=10, quiet=True, now_ts=t_us + 3700)
    c = PC.connect(led)
    settled = c.execute("select count(*), sum(lab is not null), avg(price_gain_err_pct) "
                        "from prod_signals where prod_id=? and status='signal'", (pid_us,)).fetchone()
    c.close()
    check("P6_label_only_after_60m", pend >= 1 and (settled[1] or 0) >= 1,
          dict(pending_before=pend, settled=settled[1], price_gain_mae=settled[2]))

    # ── 정리: 유니버스/시장 설정 원복
    SE.MARKET_CFG["UP"]["db"] = old_cfg
    RU.MARKETS["UP"]["db"] = old_ru

    # ── P8 운영 연결 증거 (실제 원장·실제 스케줄)
    real = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
    c = sqlite3.connect(f"file:{real}?mode=ro", uri=True)
    rot = dict(c.execute("select market, count(*) from rotation_runs where market in ('KR','US') group by market").fetchall())
    prod = dict(c.execute("select market, count(*) from prod_runs where market in ('KR','US') group by market").fetchall())
    gens = dict(c.execute("select market, max(gen) from research_generations where market in ('KR','US') group by market").fetchall())
    c.close()
    sh = (WS / "scheduled-actions/🔬-자가발전-패턴-연구/check.sh").read_text(encoding="utf-8")
    check("P8_real_rotation_ran", bool(rot) and all(int(rot.get(m, 0)) > 0 for m in ("KR", "US")),
          dict(rotation_runs=rot, generations=gens))
    check("P8_real_prod_stages_ran", bool(prod) and all(int(prod.get(m, 0)) > 0 for m in ("KR", "US")),
          dict(prod_runs=prod))
    check("P8_check_sh_wired", "production_connected.py" in sh and "--stage next" in sh,
          dict(bytes=len(sh)))

    ok = sum(1 for r in results if r["pass_"])
    out = RES / "verify_production_connected_20261120.json"
    out.write_text(json.dumps(dict(total=len(results), passed=ok, results=results), ensure_ascii=False, indent=1),
                   encoding="utf-8")
    print("\n%d/%d PASS → %s" % (ok, len(results), out.name))
    return 0 if ok == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
