#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""다음 회차부터 '판단 시점의 후보·특징·수신시각'을 자동 저장하는 스냅숏 (읽기 전용 수집).

왜 필요한가 (GPT 91차 2항 · 사용자 #19680)
  과거 후보군은 사후에 봉만 보고 다시 만들 수 있어도, **그때 실제로 무엇을 알고 있었는지**
  (영수증 도착시각)는 그 시점에 저장하지 않으면 복원되지 않는다. 그래서 11-27부터 매 회차
  판단 시점의 후보·특징·수신시각을 전진 표본으로 쌓는다. 사후 구성 표본(.p92_rank/cand.pkl)과
  이 전진 표본은 **분리 집계**한다.

무엇을 저장하나 (`<state>/daily_dev_snapshot.db`, 표 cand)
  market, ep(판단봉), day(KST), pos, ret60, ret15, rs15, rs60, tv60, turn_ratio,
  arr_max60(창 61봉 최대 도착지연 초), sig_delay(판단봉 자체 지연 초), n_receipt(창 영수증 수),
  elig(R1 자격 1/0), near(근접 후보 1/0), n_miss(자격 미달 조건 수), first_seen_at
  + rounds(at, n_markets_seen, n_elig, n_near, sec) 회차 요약

인과성
  · 판단봉 = **영수증으로 실제 도착을 확인한** 마지막 봉 (received_at <= 실행시각).
  · 특징은 그 봉까지의 봉만 쓴다. 없는 봉(무거래)은 0 거래량으로 두고, 가격은 직전 값으로 잇는다.
  · 영수증이 없는 봉은 판단봉으로 쓰지 않는다(사후 백필을 전진 표본에 섞지 않기 위해).

안전 경계
  · upbit_1m.db 는 mode=ro 로만 읽는다. 쓰기는 --state-out 디렉터리 안의 sqlite 1개 + JSON 1개.
  · 절대 예외로 밖으로 나가지 않는다(호출한 check.sh 의 예산을 잡아먹지 않도록 짧게 끝난다).
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

WS = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
FEE, SLIP = 0.0005, 0.0005
T5, T15 = 300, 900

DDL = """
create table if not exists cand(
  market text not null, ep integer not null, day text not null,
  pos real, ret60 real, ret15 real, rs15 real, rs60 real, tv60 real, turn_ratio real,
  arr_max60 real, sig_delay real, n_receipt integer, n_bars integer,
  elig integer not null default 0, near integer not null default 0, n_miss integer,
  first_seen_at text not null,
  exp_up_pct real, exp_up_state text, exp_up_version text, exp_up_basis_n integer,
  entry_ep integer, entry_px real, real_mfe_pct real, pnl_pct real, mfe_err_pct real,
  settled_at text, settle_state text,
  primary key(market, ep));
create table if not exists rounds(
  at text primary key, n_markets_seen integer, n_cand integer, n_elig integer,
  n_near integer, sec real, cutoff_ep integer, note text);
"""


GEN3_LEDGER = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state",
                           "forward_trades_gen3.json")
EXP_VERSION = "EXP_UP_MFE_WF1"
EXP_MIN = 50


def exp_up_at(now_ep):
    """판단 시점(now)까지 청산된 GEN3 거래의 MFE 중앙값. 50건 미만이면 미측정(None)."""
    try:
        with open(GEN3_LEDGER, encoding="utf-8") as f:
            d = json.load(f)
        vals = [float(t["mfe_pct"]) for t in (d.get("closed") or [])
                if t.get("mfe_pct") is not None and int(t.get("exit_ts_epoch") or 0) < now_ep]
    except Exception:
        return None, 0
    if len(vals) < EXP_MIN:
        return None, len(vals)
    vals.sort()
    n = len(vals)
    med = vals[n // 2] if n % 2 else (vals[n // 2 - 1] + vals[n // 2]) / 2.0
    return round(med, 4), n


def settle(con, a):
    """성숙(진입 후 120분)한 전진 후보의 '실현 최대 상승폭'과 오차를 기록한다.

    판단 시점 값(exp_up_pct)은 건드리지 않는다 — 오차만 계산해 남긴다.
    """
    now = int(time.time())
    due = con.execute("select market, ep, arr_max60, exp_up_pct from cand"
                      " where settled_at is null and ep <= ?", (now - 200 * 60,)).fetchall()
    src = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=15)
    src.execute("pragma busy_timeout=15000")
    n_ok = n_skip = 0
    for market, ep, arr, exp in due:
        if arr is None:
            con.execute("update cand set settled_at=?, settle_state='receipt_unknown'"
                        " where market=? and ep=?", (datetime.now(KST).isoformat(timespec="seconds"),
                                                     market, ep))
            n_skip += 1
            continue
        t_known = ep + 60 + float(arr)
        target = max(int(-(-t_known // 60) * 60), ep + 60)
        lo_s = datetime.fromtimestamp(ep - 60, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        hi_s = datetime.fromtimestamp(ep + 240 * 60, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        rows = src.execute("select ts_utc, open, high, close from candles_1m where market=?"
                           " and ts_utc>=? and ts_utc<? order by ts_utc", (market, lo_s, hi_s)).fetchall()
        if not rows:
            con.execute("update cand set settled_at=?, settle_state='no_bars' where market=? and ep=?",
                        (datetime.now(KST).isoformat(timespec="seconds"), market, ep))
            n_skip += 1
            continue
        eps = [int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
               for ts, o, h, c in rows]
        import bisect
        j = bisect.bisect_left(eps, target)
        if j >= len(eps):
            con.execute("update cand set settled_at=?, settle_state='no_entry_bar' where market=? and ep=?",
                        (datetime.now(KST).isoformat(timespec="seconds"), market, ep))
            n_skip += 1
            continue
        e_ep, e_px = eps[j], rows[j][1]
        jx = bisect.bisect_right(eps, e_ep + 120 * 60) - 1
        if jx < 0 or eps[jx] < e_ep + 105 * 60:
            con.execute("update cand set settled_at=?, settle_state='no_exit_bar' where market=? and ep=?",
                        (datetime.now(KST).isoformat(timespec="seconds"), market, ep))
            n_skip += 1
            continue
        hi = max(rows[k][2] for k in range(j, min(jx + 1, len(rows))))
        x_px = rows[jx][3]
        mfe = (hi / e_px - 1.0) * 100.0 if e_px > 0 else None
        pnl = ((x_px * (1 - FEE) * (1 - SLIP)) / (e_px * (1 + FEE) * (1 + SLIP)) * 100 - 100) if e_px > 0 else None
        err = (mfe - float(exp)) if (mfe is not None and exp is not None) else None
        con.execute("update cand set entry_ep=?, entry_px=?, real_mfe_pct=?, pnl_pct=?, mfe_err_pct=?,"
                    " settled_at=?, settle_state='settled' where market=? and ep=?",
                    (e_ep, round(e_px, 8), (round(mfe, 4) if mfe is not None else None),
                     (round(pnl, 4) if pnl is not None else None),
                     (round(err, 4) if err is not None else None),
                     datetime.now(KST).isoformat(timespec="seconds"), market, ep))
        n_ok += 1
    src.close()
    con.commit()
    out = {"at": datetime.now(KST).isoformat(timespec="seconds"), "due": len(due),
           "settled": n_ok, "skipped": n_skip}
    with open(os.path.join(a.state_out, "daily_dev_settle_last.json"), "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    if not a.quiet:
        log(json.dumps(out, ensure_ascii=False))
    return 0


def log(*a):
    print(*a, flush=True)


def r(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if (v != v or v in (float("inf"), float("-inf"))) else round(v, k)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-out", required=True, help="액션 state 디렉터리(쓰기 허용)")
    ap.add_argument("--lookback-min", type=int, default=130)
    ap.add_argument("--fresh-min", type=int, default=40, help="이보다 오래된 판단봉은 건너뛴다")
    ap.add_argument("--settle", action="store_true", help="성숙한 후보의 실현 MFE·오차만 기록")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args(argv)
    t0 = time.time()
    os.makedirs(a.state_out, exist_ok=True)
    db = os.path.join(a.state_out, "daily_dev_snapshot.db")
    con = sqlite3.connect(db, timeout=5)
    con.execute("pragma busy_timeout=5000")
    con.execute("pragma journal_mode=WAL")
    con.executescript(DDL)
    for col, typ in (("exp_up_pct", "real"), ("exp_up_state", "text"), ("exp_up_version", "text"),
                     ("exp_up_basis_n", "integer"), ("entry_ep", "integer"), ("entry_px", "real"),
                     ("real_mfe_pct", "real"), ("pnl_pct", "real"), ("mfe_err_pct", "real"),
                     ("settled_at", "text"), ("settle_state", "text")):
        try:
            con.execute("alter table cand add column %s %s" % (col, typ))
        except sqlite3.OperationalError:
            pass
    con.commit()

    if a.settle:
        rc = settle(con, a)
        con.close()
        return rc

    now = int(time.time())
    lo = now - a.lookback_min * 60
    lo_s = datetime.fromtimestamp(lo, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    # KST 오늘 자정(UTC 표기)
    kst_now = datetime.fromtimestamp(now, KST)
    day0 = int(kst_now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    day0_s = datetime.fromtimestamp(day0, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

    def ep_of(ts):
        return int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())

    src = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=15)
    src.execute("pragma busy_timeout=15000")
    rcs = src.execute(
        "select market, bar_ts, received_at from bar_receipts where bar_ts>=?", (lo - 3600,)).fetchall()
    rcmap = {}
    for m, bt, ra in rcs:
        rcmap.setdefault(m, {})[int(bt)] = int(ra)
    # 최근 수신이 있는 종목만 본다(오래된 종목은 회차를 낭비한다).
    last_rc = {m: max(d) for m, d in rcmap.items() if d}
    markets = sorted(m for m, v in last_rc.items() if v >= now - (a.fresh_min + 10) * 60)
    bar_lo = datetime.fromtimestamp(now - 130 * 60, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bar_hi = datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    # 종목별 조회는 PK(market, ts_utc) 인덱스를 쓴다 — ts_utc 만의 범위 조회는 전표 스캔(실측 20초)이다.
    by, extd = {}, {}
    for m in markets:
        rows = src.execute(
            "select ts_utc, open, high, low, close, volume from candles_1m"
            " where market=? and ts_utc>=? and ts_utc<? order by ts_utc", (m, bar_lo, bar_hi)).fetchall()
        if not rows:
            continue
        by[m] = [(ep_of(ts), o, h, l, c, v) for ts, o, h, l, c, v in rows]
        e = src.execute("select max(high), min(low) from candles_1m where market=? and ts_utc>=?",
                        (m, day0_s)).fetchone()
        extd[m] = (e[0], e[1]) if e else (None, None)
    src.close()

    # 시장 폭(중앙값) — rs15/rs60 계산용. 각 분의 전 종목 ret15/ret60 중앙값.
    acc15, acc60 = {}, {}
    for m, rows in by.items():
        for i in range(60, len(rows)):
            e, c = rows[i][0], rows[i][4]
            if c <= 0:
                continue
            c60 = rows[i - 60][4]
            if c60 > 0:
                acc60.setdefault(e, []).append(c / c60 - 1.0)
            if i >= 15 and rows[i - 15][4] > 0:
                acc15.setdefault(e, []).append(c / rows[i - 15][4] - 1.0)
    med60 = {e: sorted(v)[len(v) // 2] for e, v in acc60.items() if len(v) >= 30}
    med15 = {e: sorted(v)[len(v) // 2] for e, v in acc15.items() if len(v) >= 30}

    def med_at(d, ep, span):
        for k in range(ep, ep - span * 60 - 1, -60):
            if k in d:
                return d[k]
        return None

    rows_out, n_elig, n_near, n_seen = [], 0, 0, 0
    for m, rows in by.items():
        rcm = rcmap.get(m, {})
        # 영수증으로 실제 도착이 확인된 마지막 봉
        seen = [x for x in rows if x[0] in rcm and rcm[x[0]] <= now]
        if not seen:
            continue
        t = seen[-1][0]
        if now - (t + 60) > a.fresh_min * 60:
            continue
        n_seen += 1
        eps = [x[0] for x in rows]
        idx = {e: i for i, e in enumerate(eps)}
        i = idx[t]
        c = rows[i][4]
        j60 = i - 60
        j15 = i - 15
        if j60 < 0 or c <= 0 or rows[j60][4] <= 0:
            continue
        ret60 = (c / rows[j60][4] - 1.0) * 100.0
        ret15 = (c / rows[j15][4] - 1.0) * 100.0 if j15 >= 0 and rows[j15][4] > 0 else None
        tv60 = sum(rows[k][4] * rows[k][5] for k in range(max(0, i - 59), i + 1))
        tv15 = sum(rows[k][4] * rows[k][5] for k in range(max(0, i - 14), i + 1))
        hi, lo_ = extd.get(m, (None, None))
        pos = ((c - lo_) / (hi - lo_)) if (hi and lo_ is not None and hi > lo_) else None
        turn_ratio = (tv15 / (tv60 / 4.0)) if tv60 > 0 else None
        m60 = med_at(med60, t, 3)
        m15 = med_at(med15, t, 3)
        rs60 = (ret60 - m60 * 100.0) if m60 is not None else None
        rs15 = (ret15 - m15 * 100.0) if (ret15 is not None and m15 is not None) else None
        # 창 영수증
        win = [e for e in eps if t - 3600 <= e <= t]
        wr = [rcm[e] for e in win if e in rcm]
        arr_max = max([x - (w + 60) for w, x in zip(win, wr)], default=None) if wr else None
        sig_delay = (rcm.get(t, now) - (t + 60))
        conds = [pos is not None and pos <= 0.40,
                 ret60 <= -0.5,
                 tv60 >= 1e7,
                 c >= 10.0,
                 ((t + 9 * 3600) % 86400) // 60 >= 60]
        n_ok = sum(1 for x in conds if x)
        elig = int(all(conds))
        near = int((not elig) and n_ok >= 4)
        n_elig += elig
        n_near += near
        if not (elig or near):
            continue
        rows_out.append((m, t, datetime.fromtimestamp(t + 0, timezone.utc).astimezone(KST).strftime("%Y-%m-%d"),
                         r(pos, 4), r(ret60, 4), r(ret15, 4), r(rs15, 4), r(rs60, 4), r(tv60, 0),
                         r(turn_ratio, 3), r(arr_max, 1), r(sig_delay, 1), len(wr), len(win),
                         elig, near, 5 - n_ok, datetime.now(KST).isoformat(timespec="seconds")))
    at = datetime.now(KST).isoformat(timespec="seconds")
    # 판단 시점 예상 상승폭 — 그 시점까지 청산된 GEN3 거래의 MFE 중앙값(EXP_UP_MFE_WF1, 최소 50건).
    #   값을 처음 기록한 뒤로는 덮어쓰지 않는다(= 판단 시점 고정). 실현 최대 상승폭은 --settle 에서 따로 기록.
    exp_up, exp_n = exp_up_at(now)
    for row in rows_out:
        con.execute("insert into cand(market, ep, day, pos, ret60, ret15, rs15, rs60, tv60, turn_ratio,"
                    " arr_max60, sig_delay, n_receipt, n_bars, elig, near, n_miss, first_seen_at,"
                    " exp_up_pct, exp_up_state, exp_up_version, exp_up_basis_n)"
                    " values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
                    " on conflict(market, ep) do nothing", row + (exp_up, "estimated" if exp_up else "unmeasured",
                                                                 "EXP_UP_MFE_WF1", exp_n))
    sec = round(time.time() - t0, 2)
    con.execute("insert or replace into rounds(at, n_markets_seen, n_cand, n_elig, n_near, sec,"
                " cutoff_ep, note) values(?,?,?,?,?,?,?,?)",
                (at, n_seen, len(rows_out), n_elig, n_near, sec, now, "decision-time snapshot"))
    con.commit()
    con.close()
    last = {"at": at, "n_markets_seen": n_seen, "n_cand": len(rows_out), "n_elig": n_elig,
            "n_near": n_near, "sec": sec, "lookback_min": a.lookback_min}
    with open(os.path.join(a.state_out, "daily_dev_snapshot_last.json"), "w", encoding="utf-8") as f:
        json.dump(last, f, ensure_ascii=False, indent=1)
    if not a.quiet:
        log(json.dumps(last, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
