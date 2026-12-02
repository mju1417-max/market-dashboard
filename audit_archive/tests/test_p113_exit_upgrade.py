#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P113 — P108 청산 틀 교체(TP4/5/6 · 손절 없음 · 120분) + 표본 커버리지 확대 회귀시험.

무엇을 고정하나
  T1 구간 최대/최소(`_Range`)·첫 도달(`_first_cross`)이 완전탐색과 비트 단위로 같은가
  T2 청산 라벨(`_exit_labels`) — 손절 없는 TP4/5/6 · 120분 시간청산 · 도달분(lead) · MAE
  T3 선택 규칙(`_fifo_slots`) — 일 10건 예산 · 종목 30분 쿨다운 · **종목당 동시 3슬롯**
  T4 에피소드 CI(`_episode_stats`) — 겹치는 보유는 1건, 안 겹치면 별건, 거래수 부풀림 차단
  T5 미래 봉 교란 불변성 — 120분 라벨이 확정된 과거 표본은 미래 봉을 바꿔도 불변
  T6 엔진 평가 왕복 — 강한 신호는 승격, 무신호는 반려(게이트가 실제로 작동하는가)

전부 tmp/ 아래 사본·합성 데이터로만 돈다. 운영 DB 는 mode=ro.
실행: python3 research/tests/test_p113_exit_upgrade.py [--quick]
종료 코드 0 = PASS, 1 = FAIL.
"""
from __future__ import annotations

import argparse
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
import p108_engine as E  # noqa: E402

TMP = os.path.join(WS, "tmp", "p113_test")
os.makedirs(TMP, exist_ok=True)
RESULT = {"test": "p113_exit_upgrade", "checks": {}, "fails": []}
RNG = np.random.default_rng(113)


def ok(name, detail):
    RESULT["checks"][name] = dict(status="PASS", **detail)
    bits = " ".join(f"{k}={v}" for k, v in detail.items() if not isinstance(v, (dict, list)))
    print(f"  [PASS] {name}: {bits}")


def fail(name, msg):
    RESULT["fails"].append(f"{name}: {msg}")
    print(f"  [FAIL] {name}: {msg}")


def _brute_range(a, l, r, op="max"):
    f = max if op == "max" else min
    return np.array([f(a[i:j + 1]) for i, j in zip(l, r)], dtype=np.float64)


def _brute_first(a, l, r, thr):
    out = []
    for i, j, t in zip(l, r, thr):
        w = np.flatnonzero(a[i:j + 1] >= t)
        out.append(int(i + w[0]) if len(w) else -1)
    return np.array(out, dtype=np.int64)


# ───────────────────────────────────────────────────────────── T1
def t1_range():
    n = 400
    a = np.cumsum(RNG.normal(0, 1, n)) + 100.0
    rg_h = E._Range(a, "max")
    rg_l = E._Range(a, "min")
    l = RNG.integers(0, n - 2, 600)
    r = np.minimum(l + RNG.integers(0, 130, 600), n - 1)
    bad = 0
    for op, rg in (("max", rg_h), ("min", rg_l)):
        got = rg.query(l, r)
        want = _brute_range(a, l, r, op)
        bad += int(np.sum(~np.isclose(got, want, rtol=0, atol=1e-12)))
    thr = a[RNG.integers(0, n, 600)]
    gotk = E._first_cross(rg_h, l, r, thr, a)
    wantk = _brute_first(a, l, r, thr)
    bad += int((gotk != wantk).sum())
    if bad:
        fail("T1_range", f"{bad}건 불일치")
    else:
        ok("T1_range", dict(windows=600, first_cross_mismatch=0, max_len=int((r - l).max())))


# ───────────────────────────────────────────────────────────── T2
def t2_exit_labels():
    # 1분봉 60개(진입 전) + 130개(진입 후). 진입봉은 index 60.
    n = 200
    base = 100.0
    close = np.full(n, base)
    high = np.full(n, base)
    low = np.full(n, base)
    # 진입 후: 30분에 +4.5%, 45분에 +5.5%, 70분에 +6.5% 고점을 만든 뒤 100.5 로 마감
    close[60:] = base
    high[60:] = base
    low[60:] = base
    close[90] = base * 1.045
    high[90] = base * 1.045
    close[105] = base * 1.055
    high[105] = base * 1.055
    close[130] = base * 1.065
    high[130] = base * 1.065
    close[180] = base * 1.005
    for k in range(131, 181):
        close[k] = base * (1.005 + 0.0001 * (k - 131))
    ts = np.arange(n, dtype=np.int64) * 60 + 1_700_000_000
    jj = np.array([60], dtype=np.int64)
    ci = np.array([180], dtype=np.int64)          # 120분 뒤 봉
    entry = np.array([base])
    lab = E._exit_labels(ts, high, low, close, jj, ci, entry)
    got = {k: float(lab[k]["gross"][0]) for k, _ in E.EXITS}
    lead = {k: (float(lab[k]["lead"][0]) if np.isfinite(lab[k]["lead"][0]) else None) for k, _ in E.EXITS}
    want = {"x4": 4.0, "x5": 5.0, "x6": 6.0}
    want_lead = {"x4": 30.0, "x5": 45.0, "x6": 70.0}
    bad = []
    for k in want:
        if abs(got[k] - want[k]) > 1e-9:
            bad.append(f"{k} gross {got[k]} != {want[k]}")
        if lead[k] is None or abs(lead[k] - want_lead[k]) > 1e-9:
            bad.append(f"{k} lead {lead[k]} != {want_lead[k]}")
    if int(lab["lab5_120"][0]) != 1:
        bad.append("lab5_120 != 1")
    # 시간청산 케이스: TP6 못 닿는 경로 → 120분 종가
    high2 = np.full(n, base)
    low2 = np.full(n, base)
    close2 = np.linspace(base, base * 1.02, n)
    high2[60:] = base * 1.02
    lab2 = E._exit_labels(ts, high2, low2, close2, jj, ci, entry)
    g2 = float(lab2["x6"]["gross"][0])
    exp2 = (close2[180] / base - 1.0) * 100.0
    if abs(g2 - exp2) > 1e-6:
        bad.append(f"time exit {g2} != {exp2}")
    if float(lab2["x5"]["gross"][0]) != 5.0 and float(lab2["x5"]["gross"][0]) != exp2:
        bad.append("x5 neither TP nor time exit")
    # MAE: 진입 후 최저가가 지평 안에만 반영되는가
    low3 = np.full(n, base)
    low3[150] = base * 0.90
    low3[190] = base * 0.50          # 지평(180) 밖 — 반영되면 안 된다
    lab3 = E._exit_labels(ts, np.full(n, base), low3, close, jj, ci, entry)
    mae = float(lab3["mae120"][0])
    if abs(mae - (-10.0)) > 1e-9:
        bad.append(f"mae120 {mae} != -10 (지평 밖 -50% 침범?)")
    if bad:
        fail("T2_exit_labels", "; ".join(bad))
    else:
        ok("T2_exit_labels", dict(gross=json.dumps(got), lead=json.dumps(lead),
                                  time_exit_ok=1, mae120=mae, lab5_120=1))


# ───────────────────────────────────────────────────────────── T3
def t3_fifo_slots():
    # 한 종목이 10분 간격으로 12번 신호 → 3슬롯이면 4번째는 막힌다(쿨다운 30분도 함께 적용)
    ts = (np.arange(12) * 600).astype(np.int64) + 1_700_000_000
    day = np.zeros(12, dtype=np.int64)
    sym = np.zeros(12, dtype=np.int64)
    idx = np.arange(12)
    sel = E._fifo_slots(idx, day, ts, sym)
    # 쿨다운 30분이 먼저 걸린다: 0,30,60,90분만 통과 → 4건. 슬롯(3)은 90분에 4번째가 걸려야 한다.
    want_cd = 4
    bad = []
    if len(sel) != 3:
        bad.append(f"slots: expected 3 got {len(sel)}")   # 120분 보유 + 3슬롯 → 0,30,60분 3건
    # 쿨다운을 0 으로 두면 슬롯만 남는다
    sel2 = E._fifo_slots(idx, day, ts, sym, cd=0)
    if len(sel2) != 3:
        bad.append(f"slots-only: expected 3 got {len(sel2)}")
    # 다른 종목은 슬롯이 비어 있으므로 통과
    sym2 = np.zeros(24, dtype=np.int64)
    sym2[12:] = 1
    ts2 = np.concatenate([ts, ts])
    day2 = np.zeros(24, dtype=np.int64)
    sel3 = E._fifo_slots(np.arange(24), day2, ts2, sym2, cd=0)
    if len(sel3) != 6:
        bad.append(f"two symbols: expected 6 got {len(sel3)}")
    # 일 예산 10
    sym3 = np.arange(60, dtype=np.int64)
    sel4 = E._fifo_slots(np.arange(60), np.zeros(60, dtype=np.int64),
                         (np.arange(60) * 60).astype(np.int64), sym3, cd=0)
    if len(sel4) != E.BUDGET_PER_DAY:
        bad.append(f"daily budget: expected {E.BUDGET_PER_DAY} got {len(sel4)}")
    if bad:
        fail("T3_fifo_slots", "; ".join(bad))
    else:
        ok("T3_fifo_slots", dict(cooldown_sel=int(len(sel)), slots_only=int(len(sel2)),
                                 two_symbols=int(len(sel3)), budget=int(len(sel4))))


# ───────────────────────────────────────────────────────────── T4
def t4_episodes():
    # 같은 종목 30분 간격 5건(보유 120분 → 전부 겹침) = 에피소드 1
    ts = (np.arange(5) * 1800).astype(np.int64)
    sym = np.zeros(5, dtype=np.int64)
    day = np.zeros(5, dtype=np.int64)
    net = np.array([1.0, 2.0, 3.0, 4.0, 5.0])
    ep = E._episode_stats(day, ts, sym, net)
    bad = []
    if ep["n"] != 1:
        bad.append(f"overlap episodes {ep['n']} != 1")
    if ep["mean"] is None or abs(ep["mean"] - 3.0) > 1e-9:
        bad.append(f"episode mean {ep['mean']} != 3.0")
    # 240분 이상 벌어지면 별건
    ts2 = (np.arange(5) * 8000).astype(np.int64)
    ep2 = E._episode_stats(day, ts2, sym, net)
    if ep2["n"] != 5:
        bad.append(f"separate episodes {ep2['n']} != 5")
    # 거래 단위 CI 는 좁고 에피소드 CI 는 없는(=None) 케이스가 실제로 나오는가
    day3 = np.repeat([0, 1], 10)
    ts3 = np.concatenate([np.arange(10) * 60, np.arange(10) * 60 + 86400]).astype(np.int64)
    sym3 = np.tile(np.arange(5, dtype=np.int64), 4)
    net3 = RNG.normal(1.0, 2.0, 20)
    ep3 = E._episode_stats(day3, ts3, sym3, net3)
    if ep3["n"] < 2 or ep3["ci_lo"] is None:
        bad.append("episode CI not computed")
    if bad:
        fail("T4_episodes", "; ".join(bad))
    else:
        ok("T4_episodes", dict(overlap_n=ep["n"], separate_n=ep2["n"], mixed_n=ep3["n"],
                               mixed_ci_lo=round(ep3["ci_lo"], 3)))


# ───────────────────────────────────────────────────────────── T5
def _make_bars_db(path, t0, minutes=400, markets=4):
    con = sqlite3.connect(path)
    con.execute("""CREATE TABLE candles_1m (market TEXT NOT NULL, ts_utc TEXT NOT NULL,
                   ts_kst TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
                   close REAL NOT NULL, volume REAL NOT NULL, trade_price REAL NOT NULL,
                   PRIMARY KEY (market, ts_utc))""")
    con.execute("""CREATE TABLE bar_receipts (market TEXT NOT NULL, bar_ts INTEGER NOT NULL,
                   received_at INTEGER NOT NULL, PRIMARY KEY(market, bar_ts))""")
    rows, recs = [], []
    for mi in range(markets):
        mk = f"KRW-T{mi}"
        px = 100.0 + 10 * mi
        for k in range(minutes):
            ts = t0 + k * 60
            if mi == 3 and (k % 7) in (3, 4):        # 일부러 결번(2분) 을 만든다
                continue
            px *= (1 + RNG.normal(0, 0.004))
            h = px * (1 + abs(RNG.normal(0, 0.002)))
            lo = px * (1 - abs(RNG.normal(0, 0.002)))
            rows.append((mk, datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                         "", px, h, lo, px, 1000.0, 100000.0))
            recs.append((mk, int(ts), int(ts) + 65))
    con.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?,?)", rows)
    con.executemany("insert into bar_receipts values(?,?,?)", recs)
    con.commit()
    con.close()
    return len(rows)


def t5_invariance():
    """미래 봉 교란 — 라벨이 확정된(J+120분 ≤ T) 표본은 바뀌지 않아야 한다."""
    # 2026-12-02 수리: 종전 t0 는 2026-11-20 고정이었는데, 적재 창은 **최근 10일**이라
    #   날짜가 흐르면 표본이 0건이 되어 이 시험이 저절로 실패했다(11-30 이후).
    #   봉 구간을 "지금부터 430분 전 시작"으로 두어, T=t0+300분이 라벨 확정 경계(now-120분)와
    #   겹치게 만든다 — 전반부는 확정, 후반부는 미확정인 대조가 유지된다.
    t0 = int((datetime.now(timezone.utc).timestamp() - 430 * 60) // 60 * 60)
    src = os.path.join(TMP, "bars_A.db")
    for p in (src, src.replace("_A", "_B")):
        if os.path.exists(p):
            os.remove(p)
    n = _make_bars_db(src, t0, minutes=420, markets=4)
    shutil.copyfile(src, src.replace("_A", "_B"))
    # B: T 이후 봉만 3배/0.25배로 교란
    T = t0 + 300 * 60
    con = sqlite3.connect(src)
    rows = con.execute("select market, ts_utc, open, high, low, close, volume, trade_price from candles_1m").fetchall()
    con.close()
    con = sqlite3.connect(src.replace("_A", "_B"))
    cur = con.cursor()
    upd = []
    for mk, tsu, o, h, l, c, v, tv in rows:
        ts = int(datetime.strptime(tsu, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
        if ts > T:
            f = 3.0 if (ts // 60) % 2 else 0.25
            upd.append((o * f, h * f, l * f, c * f, mk, tsu))
    cur.executemany("update candles_1m set open=?,high=?,low=?,close=? where market=? and ts_utc=?", upd)
    con.commit()
    con.close()

    def run(db, tag):
        st = os.path.join(TMP, f"state_{tag}")
        os.makedirs(st, exist_ok=True)
        for f in os.listdir(st):
            os.remove(os.path.join(st, f))
        c = E.db_open(E.Path(st) / "p108_engine.db")
        E.build_samples(c, E.Path(db), None, 10, rebuild=True, budget_end=time.monotonic() + 120)
        rows = c.execute("select symbol, bar_ts, entry_ts, delay_s, x4_gross, x5_gross, x6_gross,"
                         " lab5_120, fmax120, mae120, c120_pct, f0, f1, f10, cov120"
                         " from p108_samples order by symbol, bar_ts").fetchall()
        c.close()
        return rows

    A = run(src, "A")
    B = run(src.replace("_A", "_B"), "B")
    if len(A) < 100 or len(A) != len(B):
        fail("T5_invariance", f"표본 수 부족/불일치 A={len(A)} B={len(B)}")
        return
    cut = T - E.HOLD * 60
    same = diff = 0
    bad = 0
    for ra, rb in zip(A, B):
        if ra[2] + E.HOLD * 60 <= T:        # 라벨 확정 구간
            same += 1
            if ra != rb:
                bad += 1
        else:
            diff += 1
            if ra != rb:
                pass
    later_changed = sum(1 for ra, rb in zip(A, B) if ra[2] + E.HOLD * 60 > T and ra != rb)
    if bad:
        fail("T5_invariance", f"J+120분 ≤ T 표본 {bad}/{same}건이 교란에 바뀌었다")
        return
    if later_changed == 0:
        fail("T5_invariance", "대조군(지평 미확정 표본)이 하나도 안 바뀌어 시험이 사후정보를 못 잡는다")
        return
    ok("T5_invariance", dict(samples=len(A), cutoff_safe=same, cutoff_safe_changed=0,
                             later_changed=later_changed, bars=int(n)))


# ───────────────────────────────────────────────────────────── T6
def t6_engine_gates():
    """합성 패널로 evaluate() 를 실제로 돌려 — 강한 신호 승격 / 무신호 반려."""
    days = 6
    bars_per_day = 40
    rows = []
    t0 = int(datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc).timestamp())
    for d in range(days):
        for s in range(12):
            for b in range(bars_per_day):
                ts = t0 + d * 86400 + b * 300 + s * 7
                good = (s % 3 == 0) and ((b + d) % 5 == 0)
                gross = 5.2 if good else -0.4
                row = dict(symbol=f"S{s}", bar_ts=ts, day_i=d, tod=b, price=100.0, entry_ts=ts + 60,
                           spread_bp=10.0, cost_pct=0.2, micro_ts=None, hf_ts=0, fwd_max=gross,
                           lab3=1 if gross >= 3 else 0, lab5=1 if gross >= 5 else 0,
                           gross_pct=gross, net_pct=gross - 0.2, hold_pct=gross, lead_min=5.0,
                           c120_pct=gross, fmax120=gross, mae120=-1.0, cov120=1.0, span60=60.0,
                           lab5_120=1 if gross >= 5 else 0,
                           x4_gross=gross, x5_gross=gross, x6_gross=gross,
                           lead4=5.0, lead5=5.0, lead6=5.0)
                for i in range(18):
                    row[f"f{i}"] = 1.0 if (good and i == 0) else 0.0
                for i in range(14):
                    row[f"m{i}"] = np.nan
                for i in range(len(E.FHF)):
                    row[f"h{i}"] = np.nan
                rows.append(row)
    df = pd.DataFrame(rows)
    for key, _tp in E.EXITS:
        df[f"{key}_net"] = df[f"{key}_gross"] - df["cost_pct"]
    prep = E._prep(df)
    alpha_eff = 0.05 / 40
    rec_ok, _, _ = E.evaluate(None, "candA", "w", "m1",
                              [dict(feature="ret5", op=">=", thr=0.5)], df, prep, "dv", alpha_eff)
    rec_no, _, _ = E.evaluate(None, "candB", "w", "m1",
                              [dict(feature="ret5", op=">=", thr=-99)], df, prep, "dv", alpha_eff)
    bad = []
    if rec_ok["verdict"] != "promoted":
        bad.append(f"strong signal verdict={rec_ok['verdict']} reason={rec_ok['reason']}")
    if rec_no["verdict"] == "promoted":
        bad.append("no-edge signal was promoted")
    if not rec_ok.get("specs") or len(rec_ok["specs"]) != 3:
        bad.append("specs not recorded (3 expected)")
    if rec_ok.get("ep_ci_lo") is None:
        bad.append("episode CI missing")
    if rec_no["verdict"] == "watch" and (rec_no.get("oos") or {}).get("mean_net", 1) > 0:
        bad.append("no-edge watch")
    if bad:
        fail("T6_engine_gates", "; ".join(bad))
    else:
        ok("T6_engine_gates", dict(strong=rec_ok["verdict"], no_edge=rec_no["verdict"],
                                   spec=rec_ok.get("spec"), ep_ci_lo=round(rec_ok["ep_ci_lo"], 3),
                                   n_ep=rec_ok.get("n_ep"), no_edge_reason=rec_no["reason"]))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    a = ap.parse_args(argv)
    print(f"P113 청산 틀 교체 회귀시험 — engine={E.ENGINE_VERSION} exit={E.EXIT_VERSION}")
    for name, fn in (("T1", t1_range), ("T2", t2_exit_labels), ("T3", t3_fifo_slots),
                     ("T4", t4_episodes), ("T5", t5_invariance), ("T6", t6_engine_gates)):
        try:
            fn()
        except Exception as exc:
            import traceback
            traceback.print_exc()
            fail(name, f"예외 {type(exc).__name__}: {exc}")
    RESULT["fails_count"] = len(RESULT["fails"])
    out = os.path.join(TMP, "result.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(RESULT, f, ensure_ascii=False, default=str, indent=1)
    print(f"\n결과: {'PASS' if not RESULT['fails'] else 'FAIL'} ({out})")
    return 0 if not RESULT["fails"] else 1


if __name__ == "__main__":
    sys.exit(main())
