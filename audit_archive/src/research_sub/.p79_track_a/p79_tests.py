#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 Track A — Shadow 수정 독립 시험(S1~S8) + 실데이터 연속 회차 시험(R).

각 시험은 **조작된 입력**으로 확인한다(동어반복 금지).
  S1 3분 미확정 → 재시작 → 계속 OPEN → 120분에 **정확히 1회** TIME 청산
  S1-DB 같은 포지션 재정산 3회 → exit 1행, exit_px 재계산 손익 100% 일치
  S2 만기 전 TP/SL → 실제 청산가(TP가격/SL가격)로 청산
  S3 동일 봉 TP·SL 동시 → AMBIGUOUS_ORDER + 보수 SL(+대안 TP 병기)
  S4 세션 종료 → SESSION_END(120분으로 부풀리지 않음)
  S5 미국 정규장 밖(프리장) 갱신 → 전일 정규장 봉 재신호 0 · 신규 정규장 봉만 평가
  S6 시장·전략 3슬롯 + 종목 60분 쿨다운
  S7 중복 실행·재시작 재처리 → 신호 부풀림 0
  S8 --state 로 쓴 원장 = 검사한 원장
  R  실데이터 임시 원장 **실제 쓰기 3회 연속**(휴장·무신호 회차 포함) + 같은 시각 재실행 0건
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import shutil
import sqlite3
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p79_track_a")
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C
import p79_feat as FE
import p79_shadow as S

KST = datetime.timezone(datetime.timedelta(hours=9))
ET = datetime.timezone(datetime.timedelta(hours=-5))
RES = []


def rec(tid, name, ok, detail):
    RES.append(dict(id=tid, name=name, pass_=bool(ok), detail=detail))
    print(("@PASS " if ok else "@FAIL ") + tid + " " + name + " :: " +
          json.dumps(detail, ensure_ascii=False)[:700], flush=True)


def mk_store(market, series, mode="full"):
    store = {}
    for s, (ts, o, h, l, c, v) in series.items():
        ts, o, h, l, c, v = (np.asarray(ts, np.int64), np.asarray(o, float), np.asarray(h, float),
                             np.asarray(l, float), np.asarray(c, float), np.asarray(v, float))
        sm, mins = C.session_mask(ts, market, mode)
        if sm.sum() < 2:
            continue
        store[s] = dict(ts=ts[sm], o=o[sm], h=h[sm], l=l[sm], c=c[sm], v=v[sm], mins=mins[sm],
                        days=C.day_index(ts[sm], market))
    return store


def fake_loader(store_all):
    def _load(market, mode, now_ts, symbols=None, fresh=True, deadline=None, active_sec=600,
              start_index=0, **kw):
        st = {}
        for s, d in store_all.items():
            m = d["ts"] <= now_ts
            if not m.any():
                continue
            dd = {k: (v[m] if isinstance(v, np.ndarray) and v.shape == d["ts"].shape else v)
                  for k, v in d.items()}
            if dd["ts"].size < C.MIN_HIST + 2 and symbols is None:
                continue
            st[s] = dd
        rc = {s: {int(t): int(t + 45) for t in d["ts"][-100:]} for s, d in st.items()}
        return st, rc, dict(n_symbols=len(st), n_loaded=len(st), n_stale=0, truncated=0,
                            listing_ms=0.0, gate="ok", next_index=0)
    return _load


def ver_low(market, threshold=-1.0):
    d = dict(S.load_version(market))
    d["threshold"] = threshold
    return d


def fresh_state(path):
    if os.path.isdir(path):
        shutil.rmtree(path)
    os.makedirs(path, exist_ok=True)
    return os.path.join(path, "p78_shadow.db")


def insert_pos(con, market, sym, e_ts, e_px, cdone, bconf, sig_id, version="TEST"):
    tp = round(e_px * 1.02, 10); sl = round(e_px * 0.985, 10)
    cols = ("sig_id,version,market,symbol,pattern,score,threshold,bar_start_ts,bar_confirm_ts,"
            "first_received_ts,calc_done_ts,decision_ts,entry_plan_ts,sim_entry_ts,entry_px,"
            "signal_close,entry_vs_signal_pct,entry_delay_sec,tp_px,sl_px,expire_ts,"
            "delayed_recovery,gate,status,status_note,created_at")
    vals = (sig_id, version, market, sym, "TEST", 0.5, 0.1, bconf - 60, bconf, bconf - 15, cdone,
            cdone, cdone, e_ts, e_px, e_px, None, None, tp, sl, e_ts + S.MAX_HOLD_SEC, 0, "OK",
            "OPEN", "seed", "t")
    q = "INSERT OR REPLACE INTO signals(" + cols + ") VALUES(" + ",".join(["?"] * len(vals)) + ")"
    con.execute(q, vals)
    con.commit()


def arr(ts0, prices, vols=None, spread=0.001):
    ts = np.arange(ts0, ts0 + 60 * len(prices), 60, dtype=np.int64)
    c = np.asarray(prices, float)
    o = np.r_[c[0], c[:-1]]
    h = np.maximum(o, c) * (1 + spread)
    l = np.minimum(o, c) * (1 - spread)
    v = np.ones(len(prices)) * 1000.0 if vols is None else np.asarray(vols, float)
    return ts, o, h, l, c, v


def pattern_series(n_flat=11, n_rise=4, n=300, t0=None):
    """시장(11종목 평평) + 상승 4종목 → P3(상대강도) 점화. 마지막 15봉은 거래량 2배."""
    t0 = int(datetime.datetime(2026, 11, 23, 3, 0, tzinfo=KST).timestamp()) if t0 is None else t0
    out = {}
    for i in range(n_flat):
        out[f"FLAT{i}"] = arr(t0, [100.0] * n, vols=[1e6] * n)
    for i in range(n_rise):
        p = [100.0] * (n - 30) + list(np.linspace(100.0, 101.5, 30))
        v = [1e6] * (n - 15) + [2e6] * 15
        out[f"RISE{i}"] = arr(t0, p, vols=v)
    return out


def extend(series, k=10, step=0.15):
    """상승 종목만 k봉 더 상승, 평평 종목은 유지."""
    out = {}
    for s, (ts, o, h, l, c, v) in series.items():
        last = c[-1]
        if s.startswith("RISE"):
            p = list(last + step * np.arange(1, k + 1))
            vv = [2e6] * k
        else:
            p = [last] * k
            vv = [1e6] * k
        add = arr(int(ts[-1]) + 60, p, vols=vv)
        out[s] = tuple(np.concatenate([a, b]) for a, b in
                       zip((ts, o, h, l, c, v), add))
    return out


# ───────────────────────────────────────────────────────────── S1~S4 정산
def test_settlement(tmp):
    t0 = int(datetime.datetime(2026, 11, 23, 3, 0, tzinfo=KST).timestamp())
    ts, o, h, l, c, v = arr(t0, [100.0] * 243)
    d = dict(ts=ts, o=o, h=h, l=l, c=c, v=v, mins=C.minute_of_day(ts, "UP"), days=C.day_index(ts, "UP"))
    e_ts, e_px = int(ts[240]), 100.0
    tp, sl = e_px * 1.02, e_px * 0.985
    r3 = S.settle_one(d, e_ts, e_px, tp, sl, e_ts + 180, None)
    r4 = S.settle_one(d, e_ts, e_px, tp, sl, e_ts + 240, None)
    prices2 = [100.0] * (241 + 121)
    ts2, o2, h2, l2, c2, v2 = arr(t0, prices2)
    d2 = dict(ts=ts2, o=o2, h=h2, l=l2, c=c2, v=v2, mins=C.minute_of_day(ts2, "UP"),
              days=C.day_index(ts2, "UP"))
    r_pre = S.settle_one(d2, e_ts, e_px, tp, sl, e_ts + 7200 - 30, None)
    r_end = S.settle_one(d2, e_ts, e_px, tp, sl, e_ts + 7200, None)
    r_late = S.settle_one(d2, e_ts, e_px, tp, sl, e_ts + 7200 + 900, None)
    ok = (r3["status"] == "OPEN" and r4["status"] == "OPEN" and r_pre["status"] == "OPEN"
          and r_end["status"] == "SETTLED" and r_end["reason"] == "TIME"
          and int(r_end["exit_ts"]) == e_ts + 7200 and int(r_late["exit_ts"]) == e_ts + 7200
          and abs(r_end["exit_px"] - 100.0) < 1e-9)
    rec("S1", "3분 미확정→재시작 OPEN 유지→120분 정확히 1회 청산", ok,
        dict(min3=r3, min4=r4, before_expiry=r_pre["status"],
             at_expiry={k: r_end[k] for k in ("status", "reason", "exit_ts", "exit_px", "net_pct")},
             later_exit_ts=int(r_late["exit_ts"])))

    p_tp = [100.0] * 250 + [103.0] + [103.0] * 20
    ts3, o3, h3, l3, c3, v3 = arr(t0, p_tp)
    d3 = dict(ts=ts3, o=o3, h=h3, l=l3, c=c3, v=v3, mins=C.minute_of_day(ts3, "UP"),
              days=C.day_index(ts3, "UP"))
    e3 = int(ts3[240])
    act = S.settle_one(d3, e3, 100.0, 102.0, 98.5, e3 + 3600, None)
    p_sl = [100.0] * 250 + [97.0] + [97.0] * 20
    ts4, o4, h4, l4, c4, v4 = arr(t0, p_sl)
    d4 = dict(ts=ts4, o=o4, h=h4, l=l4, c=c4, v=v4, mins=C.minute_of_day(ts4, "UP"),
              days=C.day_index(ts4, "UP"))
    slr = S.settle_one(d4, e3, 100.0, 102.0, 98.5, e3 + 3600, None)
    ok2 = (act["reason"] == "TP" and abs(act["exit_px"] - 102.0) < 1e-9
           and abs(act["net_pct"] - 2.0) < 1e-9 and slr["reason"] == "SL"
           and abs(slr["exit_px"] - 98.5) < 1e-9 and abs(slr["net_pct"] + 1.5) < 1e-9)
    rec("S2", "만기 전 TP/SL 도달 → 실제 청산가로 청산(손익=가격 재계산)", ok2,
        dict(tp={k: act[k] for k in ("reason", "exit_px", "net_pct", "exit_ts", "hold_min")},
             sl={k: slr[k] for k in ("reason", "exit_px", "net_pct", "hold_min")}))

    ts6, o6, h6, l6, c6, v6 = arr(t0, [100.0] * 246 + [103.0])
    h6[-1] = 103.0; l6[-1] = 97.0
    d6 = dict(ts=ts6, o=o6, h=h6, l=l6, c=c6, v=v6, mins=C.minute_of_day(ts6, "UP"),
              days=C.day_index(ts6, "UP"))
    amb = S.settle_one(d6, e3, 100.0, 102.0, 98.5, e3 + 3600, None)
    ok3 = (amb["reason"] == "AMBIGUOUS_ORDER" and amb["ambiguous"] == 1
           and abs(amb["net_pct"] + 1.5) < 1e-9 and abs(amb["net_alt"] - 2.0) < 1e-9
           and abs(amb["exit_px"] - 98.5) < 1e-9)
    rec("S3", "동일 봉 TP·SL 동시 → AMBIGUOUS_ORDER + 보수 SL(대안 TP 병기)", ok3,
        {k: amb[k] for k in ("reason", "exit_px", "net_pct", "net_alt", "ambiguous")})

    day = datetime.datetime(2026, 11, 23, 9, 0, tzinfo=KST)
    ts7, o7, h7, l7, c7, v7 = arr(int(day.timestamp()), [100.0] * 384)
    d7 = dict(ts=ts7, o=o7, h=h7, l=l7, c=c7, v=v7, mins=C.minute_of_day(ts7, "KR"),
              days=C.day_index(ts7, "KR"))
    e7 = int(ts7[380])
    sess_end = int(day.timestamp()) + 390 * 60
    r_sess = S.settle_one(d7, e7, 100.0, 102.0, 98.5, sess_end + 600, sess_end)
    ok4 = (r_sess["status"] == "SETTLED" and r_sess["reason"] == "SESSION_END"
           and int(r_sess["exit_ts"]) == int(ts7[-1]) + 60 and r_sess["hold_min"] < 120)
    rec("S4", "세션 종료 전 만기 → SESSION_END(120분으로 부풀리지 않음)", ok4,
        {k: r_sess.get(k) for k in ("status", "reason", "exit_ts", "hold_min", "net_pct")})

    # S1-DB: 재정산 3회 → exit 1행
    db = fresh_state(os.path.join(tmp, "s1db"))
    cnn = S.open_state(db); cnn.close()
    c2 = sqlite3.connect(db)
    insert_pos(c2, "UP", "KRW-T1", e_ts, 100.0, e_ts - 60, e_ts - 30, "sig-s1")
    c2.close()
    ld = fake_loader({"KRW-T1": d2})
    for k in range(3):
        S.tick(["UP"], db, now_ts=e_ts + 7200 + k * 300, max_sec=10, loader=ld, verbose=False,
               version_override={"UP": ver_low("UP")}, settle_only=True)
    c2 = sqlite3.connect(db)
    ne = c2.execute("SELECT COUNT(*) FROM exits WHERE sig_id='sig-s1'").fetchone()[0]
    row = c2.execute("SELECT exit_px,entry_px,net_pct,net_after_cost,recomputed_pct,reason,exit_ts "
                     "FROM exits WHERE sig_id='sig-s1'").fetchone()
    sig = c2.execute("SELECT status FROM signals WHERE sig_id='sig-s1'").fetchone()[0]
    c2.close()
    ok5 = (ne == 1 and row is not None and abs(row[2] - row[4]) < 1e-12
           and abs(row[3] - (row[2] - 0.2)) < 1e-12 and sig == "SETTLED")
    rec("S1-DB", "재정산 3회에도 exit 1행 · exit_px 재계산 손익 100% 일치", ok5,
        dict(n_exits=ne, exit_px=row[0] if row else None, net=row[2] if row else None,
             recomputed=row[4] if row else None, net_after_cost=row[3] if row else None,
             reason=row[5] if row else None, status=sig))


# ───────────────────────────────────────────────────────────── S5 미국 세션
def test_us_session(tmp):
    fri = int(datetime.datetime(2026, 11, 20, 9, 30, tzinfo=ET).timestamp())
    mon = int(datetime.datetime(2026, 11, 23, 4, 0, tzinfo=ET).timestamp())
    fri_close = int(datetime.datetime(2026, 11, 20, 15, 59, tzinfo=ET).timestamp())
    mon_open = int(datetime.datetime(2026, 11, 23, 9, 30, tzinfo=ET).timestamp())
    series = {}
    for i in range(12):
        reg = arr(fri, [50.0] * 390)
        post = arr(fri + 390 * 60, [50.0] * 240, vols=[0.0] * 240)      # 애프터(거래량 0)
        pre = arr(mon, [50.0] * 330, vols=[0.0] * 330)                  # 월 프리장
        series[f"SYM{i:02d}"] = tuple(np.concatenate([reg[k], post[k], pre[k]]) for k in range(6))
    store1 = mk_store("US", series, mode="regular")
    db = fresh_state(os.path.join(tmp, "us1"))
    vlow = ver_low("US")
    r1 = S.tick(["US"], db, now_ts=fri_close + 60, max_sec=10, loader=fake_loader(store1),
                verbose=False, version_override={"US": vlow})
    c = sqlite3.connect(db)
    cur1 = c.execute("SELECT COUNT(*),MAX(last_bar_ts) FROM cursors WHERE market='US'").fetchone()
    sig1 = c.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
    c.close()
    # 프리장: 애프터·프리 봉이 들어와도 전일 정규장 봉 재평가/재신호 0
    r2 = S.tick(["US"], db, now_ts=int(datetime.datetime(2026, 11, 23, 8, 0, tzinfo=ET).timestamp()),
                max_sec=10, loader=fake_loader(store1), verbose=False,
                version_override={"US": vlow})
    c = sqlite3.connect(db)
    cur2 = c.execute("SELECT COUNT(*),MAX(last_bar_ts) FROM cursors WHERE market='US'").fetchone()
    sig2 = c.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
    c.close()
    # 월 09:31: 새 정규장 봉 1개만
    series2 = {}
    for s, (ts, o, h, l, c_, v) in series.items():
        add = arr(mon_open, [50.5], vols=[1e6])
        series2[s] = tuple(np.concatenate([a, b]) for a, b in zip((ts, o, h, l, c_, v), add))
    store2 = mk_store("US", series2, mode="regular")
    r3 = S.tick(["US"], db, now_ts=mon_open + 90, max_sec=10, loader=fake_loader(store2),
                verbose=False, version_override={"US": vlow})
    c = sqlite3.connect(db)
    cur3 = c.execute("SELECT COUNT(*),MAX(last_bar_ts) FROM cursors WHERE market='US'").fetchone()
    bad = c.execute("SELECT COUNT(*) FROM signals WHERE bar_start_ts<>?", (mon_open,)).fetchone()[0]
    newsig = c.execute("SELECT COUNT(*) FROM signals WHERE bar_start_ts=?", (mon_open,)).fetchone()[0]
    c.close()
    ok = (r2[0]["n_bars"] == 0 and r2[0]["n_signals"] == 0 and cur2[1] == cur1[1] and sig2 == sig1
          and r3[0]["n_bars"] == 12 and cur3[1] == mon_open and bad == 0)
    rec("S5", "미국 정규장 밖 갱신 → 전일 정규장 봉 재신호 0 · 신규 정규장 봉만 평가", ok,
        dict(friday=dict(bars=r1[0]["n_bars"], signals=r1[0]["n_signals"], cursor=cur1[1]),
             premarket=dict(bars=r2[0]["n_bars"], signals=r2[0]["n_signals"], cursor=cur2[1],
                            note=r2[0]["note"]),
             monday_open=dict(bars=r3[0]["n_bars"], signals=r3[0]["n_signals"], cursor=cur3[1],
                              expected=mon_open, non_mon_bar_signals=bad, mon_bar_signals=newsig)))


# ───────────────────────────────────────────────────────────── S6 슬롯/쿨다운
def test_slots_cooldown(tmp):
    ser = pattern_series(n_flat=11, n_rise=4, n=300)
    store = mk_store("UP", ser)
    db = fresh_state(os.path.join(tmp, "slot"))
    now = int(ser["RISE0"][0][-1]) + 60
    r1 = S.tick(["UP"], db, now_ts=now, max_sec=15, loader=fake_loader(store), verbose=False,
                version_override={"UP": ver_low("UP")})
    c = sqlite3.connect(db)
    g1 = c.execute("SELECT gate,status,COUNT(*) FROM signals GROUP BY gate,status").fetchall()
    c.close()
    ser2 = extend(ser, k=10)
    store2 = mk_store("UP", ser2)
    r2 = S.tick(["UP"], db, now_ts=int(ser2["RISE0"][0][-1]) + 60, max_sec=15,
                loader=fake_loader(store2), verbose=False, version_override={"UP": ver_low("UP")})
    c = sqlite3.connect(db)
    g2 = c.execute("SELECT gate,COUNT(*) FROM signals GROUP BY gate").fetchall()
    ent = c.execute("SELECT COUNT(*) FROM signals WHERE status IN ('OPEN','PENDING_ENTRY')").fetchone()[0]
    c.close()
    entered = sum(v for gg, st, v in g1 if gg == "OK")
    slot = sum(v for gg, st, v in g1 if gg == "SLOT_FULL")
    cool = sum(v for gg, v in g2 if gg == "COOLDOWN")
    ok = entered == 3 and slot >= 1 and cool >= 1 and ent == 3
    rec("S6", "시장·전략 3슬롯 · 종목 60분 쿨다운 적용", ok,
        dict(round1=g1, round1_entered=entered, round1_slot_full=slot,
             round2=g2, round2_cooldown=cool, open_positions=ent,
             round2_blocked_cooldown=r2[0]["n_blocked_cooldown"]))


# ───────────────────────────────────────────────────────────── S7 중복
def test_idempotent(tmp):
    ser = pattern_series(n_flat=11, n_rise=1, n=300)
    store = mk_store("UP", ser)
    db = fresh_state(os.path.join(tmp, "idem"))
    now = int(ser["RISE0"][0][-1]) + 60
    ld = fake_loader(store)
    # 워밍업(커서 형성)
    S.tick(["UP"], db, now_ts=now - 300, max_sec=10, loader=ld, verbose=False,
           version_override={"UP": ver_low("UP")})
    snap = os.path.join(tmp, "idem_snap.db")
    db2 = os.path.join(tmp, "idem2.db")
    for p in (snap, db2):
        if os.path.exists(p):
            os.remove(p)
    src = sqlite3.connect(db); dst = sqlite3.connect(snap); src.backup(dst); src.close(); dst.close()
    src = sqlite3.connect(snap); dst = sqlite3.connect(db2); src.backup(dst); src.close(); dst.close()
    r1 = S.tick(["UP"], db, now_ts=now, max_sec=10, loader=ld, verbose=False,
                version_override={"UP": ver_low("UP")})
    c = sqlite3.connect(db); a = c.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
    s1 = c.execute("SELECT COALESCE(SUM(n_signals),0) FROM ticks").fetchone()[0]; c.close()
    r2 = S.tick(["UP"], db, now_ts=now, max_sec=10, loader=ld, verbose=False,
                version_override={"UP": ver_low("UP")})
    c = sqlite3.connect(db); b = c.execute("SELECT COUNT(*) FROM signals").fetchone()[0]; c.close()
    # 크래시 재시작: 같은 회차를 **사전 스냅샷**에서 두 번 실행
    S.tick(["UP"], db2, now_ts=now, max_sec=10, loader=ld, verbose=False,
           version_override={"UP": ver_low("UP")})
    S.tick(["UP"], db2, now_ts=now, max_sec=10, loader=ld, verbose=False,
           version_override={"UP": ver_low("UP")})
    c = sqlite3.connect(db2)
    d = c.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
    dup = c.execute("SELECT COUNT(*)-COUNT(DISTINCT sig_id) FROM signals").fetchone()[0]
    c.close()
    ok = (a == b == d and r2[0]["n_signals"] == 0 and dup == 0 and s1 == a)
    rec("S7", "중복 실행·크래시 재시작 재처리 → 신호 부풀림 0", ok,
        dict(round1=a, tick_sum_rounds=s1, same_now_rerun=b, crash_restart_twice=d, dup_rows=dup,
             new_round2=r2[0]["n_signals"], note="회차 사전 스냅샷 원장에서 같은 회차를 두 번 재실행"))


# ───────────────────────────────────────────────────────────── S8 --state
def test_state_path(tmp):
    d1 = os.path.join(tmp, "stA"); d2 = os.path.join(tmp, "stB")
    for d in (d1, d2):
        if os.path.isdir(d):
            shutil.rmtree(d)
    S.tick(["UP"], os.path.join(d1, "p78_shadow.db"), now_ts=int(time.time()), max_sec=6, verbose=False)
    st = S.status(os.path.join(d1, "p78_shadow.db"), verbose=False)
    ok = os.path.exists(os.path.join(d1, "p78_shadow.db")) and not os.path.exists(d2) \
        and any(x["market"] == "UP" for x in st["ticks_by_market"])
    rec("S8", "--state 로 쓴 원장 = 검사한 원장", ok,
        dict(state_dir=d1, ticks=st["ticks_by_market"], other_dir_exists=os.path.exists(d2)))


# ───────────────────────────────────────────────────────────── R 실데이터 3회
def test_real_rounds(tmp):
    db = fresh_state(os.path.join(tmp, "real"))
    now = int(time.time())
    rounds, sums = [], {}
    for k in (3, 2, 1):
        r = S.tick(["UP", "KR", "US"], db, now_ts=now - k * 300, max_sec=42, verbose=False)
        rounds.append([{kk: x.get(kk) for kk in ("market", "session_state", "n_bars", "n_signals",
                                                 "n_settled", "n_open_remaining", "n_expired",
                                                 "elapsed_ms", "note", "truncated")} for x in r])
        for x in r:
            sums[x["market"]] = sums.get(x["market"], 0) + x.get("n_signals", 0)
    r4 = S.tick(["UP", "KR", "US"], db, now_ts=now - 300, max_sec=42, verbose=False)
    c = sqlite3.connect(db)
    ticks = c.execute("SELECT market,COUNT(*) FROM ticks GROUP BY market").fetchall()
    sigs = c.execute("SELECT market,COUNT(*) FROM signals GROUP BY market").fetchall()
    statuses = c.execute("SELECT market,status,COUNT(*) FROM signals GROUP BY market,status").fetchall()
    ex = c.execute("SELECT COUNT(*),COUNT(DISTINCT sig_id) FROM exits").fetchone()
    arith = c.execute("SELECT MAX(ABS(net_pct-recomputed_pct)),MAX(ABS(net_after_cost-(net_pct-0.2))) "
                      "FROM exits").fetchone()
    cur = c.execute("SELECT market,COUNT(*),MIN(last_bar_ts),MAX(last_bar_ts) FROM cursors "
                    "GROUP BY market").fetchall()
    c.close()
    tot = dict(sigs)
    ok = (all(t[1] >= 3 for t in ticks)
          and all(tot.get(m, 0) == sums.get(m, 0) for m in sums)
          and all(x.get("n_signals", 0) == 0 for x in r4)
          and ex[0] == ex[1] and (arith[0] is None or arith[0] < 1e-9))
    rec("R", "실데이터 임시 원장 실제 쓰기 3회 연속 + 같은 시각 재실행 0건", ok,
        dict(rounds=rounds, ticks=ticks, signal_sum_by_round=sums, signals_db=tot,
             statuses=statuses, exits=dict(n=ex[0], distinct=ex[1]), arith_max_abs_diff=arith[0],
             cursors=cur, rerun_new=[x.get("n_signals") for x in r4]))


# ───────────────────────────────────────────────────────────── S9 텔레그램(모의 발송기)
def ins_sig(con, sig_id, market, sym, pattern, score, thr, bconf, rcv, cdone, gate="OK",
            status="PENDING_ENTRY", e_ts=None, e_px=None):
    cols = ("sig_id,version,market,symbol,pattern,score,threshold,bar_start_ts,bar_confirm_ts,"
            "first_received_ts,calc_done_ts,decision_ts,entry_plan_ts,sim_entry_ts,entry_px,"
            "signal_close,entry_vs_signal_pct,entry_delay_sec,tp_px,sl_px,expire_ts,"
            "delayed_recovery,gate,status,status_note,created_at")
    vals = (sig_id, "V1", market, sym, pattern, score, thr, bconf - 60, bconf, rcv, cdone, cdone,
            cdone, e_ts, e_px, e_px, None, None,
            (round(e_px * 1.02, 10) if e_px else None), (round(e_px * 0.985, 10) if e_px else None),
            (e_ts + 7200 if e_ts else None), 0, gate, status, "", "t")
    con.execute("INSERT OR REPLACE INTO signals(" + cols + ") VALUES(" + ",".join(["?"] * len(vals)) + ")",
                vals)


def test_notify(tmp):
    db = fresh_state(os.path.join(tmp, "notify"))
    con = S.open_state(db)
    t0 = int(datetime.datetime(2026, 11, 23, 3, 0, tzinfo=KST).timestamp())
    bconf = t0
    sid_x = "v|UP|KRW-X|" + str(bconf)
    sid_y = "v|UP|KRW-Y|" + str(bconf - 60)
    ins_sig(con, sid_x, "UP", "KRW-X", "P3_REL_STRENGTH", 0.231, 0.2205, bconf, bconf - 20, bconf)
    ins_sig(con, sid_y, "UP", "KRW-Y", "P3_REL_STRENGTH", 0.30, 0.2205, bconf - 60, bconf - 65, bconf - 60,
            status="OPEN", e_ts=bconf - 60, e_px=100.0)
    con.execute("INSERT INTO exits(sig_id,exit_ts,exit_px,entry_px,reason,hold_min,obs_bars,net_pct,"
                "net_after_cost,recomputed_pct,net_alt_pct,ambiguous,settle_seq,settled_at) "
                "VALUES(?,?,98.5,100.0,'SL',12.0,12,-1.5,-1.7,-1.5,NULL,0,1,'t')", (sid_y, t0 + 720))
    con.commit()
    sent = []

    class FakeTG:
        ready = True
        reason = None
        fail = False

        def send(self, text):
            if FakeTG.fail:
                self.reason = "network"
                return False
            sent.append(text)
            return True

    mod = type(sys)("telegram_reporter")
    mod.Telegram = FakeTG
    sys.modules["telegram_reporter"] = mod
    st = [dict(_new_ids=[sid_x], _settled_ids=[sid_y])]
    n1 = S.notify_pending(con, st, bconf + 60)
    n2 = S.notify_pending(con, st, bconf + 120)
    body = sent[0] if sent else ""
    head_ok = body.startswith("<b>[전진검증 중 · 실험 후보 (비거래)]</b>")
    has_sig = "KRW-X" in body and "P3_REL_STRENGTH" in body
    has_exit = "KRW-Y" in body and "SL" in body and "-1.70" in body
    dedupe_ok = (n1["sent"] is True and n2["sent"] is False and n2.get("reason") == "already_notified")
    FakeTG.fail = True
    sig2 = "v|UP|KRW-Z|" + str(bconf + 600)
    ins_sig(con, sig2, "UP", "KRW-Z", "P2_PULLBACK", 0.31, 0.2205, bconf + 600, bconf + 590, bconf + 600)
    con.commit()
    n3 = S.notify_pending(con, [dict(_new_ids=[sig2])], bconf + 660)
    FakeTG.fail = False
    n4 = S.notify_pending(con, [dict(_new_ids=[sig2])], bconf + 720)
    n5 = S.notify_pending(con, [dict(_new_ids=[])], bconf + 780)
    ok = (head_ok and has_sig and has_exit and dedupe_ok and n3["sent"] is False and n4["sent"] is True
          and n5.get("reason") == "nothing_new")
    rec("S9", "텔레그램 직송: 머리표·신호/청산 본문·중복 가드·실패 재시도·무신호 0건", ok,
        dict(head=head_ok, has_signal=has_sig, has_exit=has_exit, dedupe=dedupe_ok,
             fail_then_retry=[n3["sent"], n4["sent"]], no_new=n5.get("reason"), body=body[:420]))
    con.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default="<WORKSPACE>/research/.p79_track_a/out/verify_track_a.json")
    a = ap.parse_args()
    os.makedirs(os.path.dirname(a.json), exist_ok=True)
    tmp = "<WORKSPACE>/research/.p79_track_a/tmp_tests"
    if os.path.isdir(tmp):
        shutil.rmtree(tmp)
    os.makedirs(tmp, exist_ok=True)
    test_settlement(tmp)
    test_us_session(tmp)
    test_slots_cooldown(tmp)
    test_idempotent(tmp)
    test_state_path(tmp)
    test_notify(tmp)
    test_real_rounds(tmp)
    out = dict(generated_kst=datetime.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               note="조작 입력 독립 시험. 총 10종(S1,S1-DB,S2,S3,S4,S5,S6,S7,S8,R).",
               total=len(RES), passed=sum(1 for r in RES if r["pass_"]),
               failed=sum(1 for r in RES if not r["pass_"]), tests=RES)
    json.dump(out, open(a.json, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(dict(total=out["total"], passed=out["passed"], failed=out["failed"]),
                     ensure_ascii=False))
    return 0 if out["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
