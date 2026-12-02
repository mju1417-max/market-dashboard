#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P4-A 회귀시험 — 7일 삭제 전 압축 특징의 정확성·멱등성·미래 불변성·삭제 후 재현 (2026-12-02).

T1 집계 정확성   : 15초 스냅숏 4개 → 5분 버킷 특징(평균·마지막·변화율) 손계산 일치
T2 멱등성       : 같은 날짜를 두 번 빌드해도 행/값이 늘거나 바뀌지 않는다
T3 미래 불변성   : 버킷 이후 스냅숏을 교란해도 그 버킷 특징이 비트 단위로 같다 + as-of 조회
T4 삭제 후 재현   : 원본(사본) 행을 지운 뒤에도 압축 특징이 그대로 서비스되고 일 요약이 재계산과 일치
"""
from __future__ import annotations

import os
import shutil
import sqlite3
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import p4_ob_compaction as P4

TMP = "<WORKSPACE>/tmp/p234/p4_test"
DAY = "2026-11-30"
B0 = 1796028000            # 2026-11-30 10:00 KST
B1 = B0 + 300


def make_dbs(perturb=False):
    os.makedirs(TMP, exist_ok=True)
    src = os.path.join(TMP, "ob.db")
    cand = os.path.join(TMP, "cand.db")
    micro = os.path.join(TMP, "micro.db")
    for p in (src, cand, micro):
        if os.path.exists(p):
            os.remove(p)
    s = sqlite3.connect(src)
    s.executescript("""
    CREATE TABLE ob_hf(market TEXT, ts INTEGER, ob_ms INTEGER, ask1 INTEGER, bid1 INTEGER,
      ask1_sz REAL, bid1_sz REAL, spread_bp10 INTEGER, ask5_krw INTEGER, bid5_krw INTEGER,
      imb5_bp INTEGER, imb_all_bp INTEGER, PRIMARY KEY(market, ts)) WITHOUT ROWID;
    CREATE TABLE snaps(snap_ts INTEGER PRIMARY KEY, n_rows INTEGER, n_miss INTEGER, recv_s REAL,
      http TEXT, err TEXT);
    """)
    rows = []
    # KRW-A: 10:00 버킷 4스냅숏 — ask5=100, bid5=200 (깊이 불균형 +3333bp), imb5 = -100,-50,0,50 → mean -25, last 50
    for i, imb in enumerate([-100, -50, 0, 50]):
        rows.append(("KRW-A", B0 + i * 15, B0 + i * 15, 1000, 1000, 10.0 + i, 20.0 + i, 10,
                     100.0, 200.0, imb, imb * 2))
    # KRW-A: 10:05 버킷 4스냅숏 (변화율 계산 대상)
    for i, imb in enumerate([150, 150, 150, 150]):
        rows.append(("KRW-A", B1 + i * 15, B1 + i * 15, 1000, 1000, 10.0, 20.0, 12,
                     110.0, 220.0, imb, imb * 2))
    # KRW-B: 10:00 버킷 2스냅숏
    for i, imb in enumerate([-300, -100]):
        rows.append(("KRW-B", B0 + i * 30, B0 + i * 30, 500, 500, 5.0, 5.0, 20,
                     50.0, 40.0, imb, imb))
    if perturb:
        # 10:00 버킷 **이후** 시각의 스냅숏을 크게 교란 — T3 에서 10:00 특징이 변하면 안 된다
        for i in range(4):
            rows.append(("KRW-A", B0 + 600 + i * 15, B0 + 600 + i * 15, 99999, 1, 1e9, 1e9, 999,
                         1e12, 1.0, 999999, 999999))
    s.executemany("insert or replace into ob_hf values(?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    s.commit()
    s.close()
    c = sqlite3.connect(cand)
    c.executescript("""CREATE TABLE candles_1m(market TEXT, ts_utc TEXT, ts_kst TEXT, open REAL, high REAL,
    low REAL, close REAL, volume REAL, trade_price REAL);""")
    import datetime as dt
    lo, hi = P4.day_bounds(DAY)
    for mk, px, tv in (("KRW-A", 1000.0, 5e7), ("KRW-B", 500.0, 2e7)):
        for k in range(0, 1440):
            t = lo + k * 60
            c.execute("insert into candles_1m values(?,?,?,?,?,?,?,?,?)",
                      (mk, dt.datetime.utcfromtimestamp(t).strftime("%Y-%m-%dT%H:%M:%S"),
                       dt.datetime.utcfromtimestamp(t + 9 * 3600).strftime("%Y-%m-%dT%H:%M:%S"),
                       px, px, px, px, 1.0, tv / 1440.0))
    c.commit()
    c.close()
    m = sqlite3.connect(micro)
    m.execute("create table micro_5m(market TEXT, ts INTEGER, buy_ratio_bp INTEGER, PRIMARY KEY(market,ts))")
    m.commit()
    m.close()
    return src, cand, micro


def get(db_path, sql, params=()):
    c = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True)
    r = c.execute(sql, params).fetchall()
    c.close()
    return r


def main():
    ok = []
    src, cand, micro = make_dbs()
    out = os.path.join(TMP, "compact.db")
    if os.path.exists(out):
        os.remove(out)
    st = P4.build([DAY], out=out, src=src, cand=cand, micro=micro, min_tv5=0, quiet=True)
    row = get(out, "select * from ob_feat_5m where market='KRW-A' and bucket_ts=?", (B0,))[0]
    cols = [d[1] for d in get(out, "pragma table_info(ob_feat_5m)")]
    d = dict(zip(cols, row))
    checks = {
        "n_snap": (d["n_snap"], 4),
        "imb5_mean": (d["imb5_mean"], -25),
        "imb5_last": (d["imb5_last"], 50),
        "spread_mean": (d["spread_mean"], 10),
        "spread_last": (d["spread_last"], 10),
        "bid5_mean": (d["bid5_mean"], 200.0),
        "ask5_mean": (d["ask5_mean"], 100.0),
        "depth_imb_bp": (round(d["depth_imb_bp"], 1), 3333.3),
        "d_imb5_5m": (d["d_imb5_5m"], None),
    }
    ok.append(("T1 5분 집계 손계산 일치", all(a == b or (isinstance(a, float) and isinstance(b, float)
                                                     and abs(a - b) < 0.2) for a, b in checks.values()),
               checks))
    row1 = get(out, "select * from ob_feat_5m where market='KRW-A' and bucket_ts=?", (B1,))[0]
    d1 = dict(zip(cols, row1))
    ok.append(("T1b 변화율(직전 버킷 - 이번 버킷)", d1["d_imb5_5m"] == 150 - 50, d1["d_imb5_5m"]))

    # T2 멱등성
    n1 = get(out, "select count(*) from ob_feat_5m")[0][0]
    P4.build([DAY], out=out, src=src, cand=cand, micro=micro, min_tv5=0, quiet=True)
    n2 = get(out, "select count(*) from ob_feat_5m")[0][0]
    row2 = get(out, "select * from ob_feat_5m where market='KRW-A' and bucket_ts=?", (B0,))[0]
    ok.append(("T2 멱등성", n1 == n2 and row == row2, (n1, n2)))

    # T3 미래 불변성 — 이후 스냅숏 교란
    src2, cand2, micro2 = make_dbs(perturb=True)
    out2 = os.path.join(TMP, "compact_perturbed.db")
    if os.path.exists(out2):
        os.remove(out2)
    P4.build([DAY], out=out2, src=src2, cand=cand2, micro=micro2, min_tv5=0, quiet=True)
    row3 = get(out2, "select * from ob_feat_5m where market='KRW-A' and bucket_ts=?", (B0,))[0]
    fa = P4.features_at("KRW-A", B0 + 120, path=out2)
    fb = P4.features_at("KRW-A", B1 + 60, path=out2)
    ok.append(("T3 미래 교란 불변", row3 == row, row3 == row))
    ok.append(("T3b as-of 조회", fa["bucket_ts"] == B0 and fb["bucket_ts"] == B1,
               (fa["bucket_ts"], fb["bucket_ts"])))

    # T4 원본 삭제 후 재현
    s = sqlite3.connect(src)
    lo, hi = P4.day_bounds(DAY)
    dele = s.execute("delete from ob_hf where ts>=? and ts<?", (lo, hi)).rowcount
    s.commit()
    left = s.execute("select count(*) from ob_hf").fetchone()[0]
    s.close()
    served = P4.features_at("KRW-A", B0 + 30, path=out)
    ok.append(("T4 삭제 후 특징 서비스", dele > 0 and left == 0 and served is not None
               and served["imb5_last"] == 50, (dele, left, served and served["imb5_last"])))
    summ = get(out, "select imb5_mean, spread_mean from ob_feat_day where market='KRW-A' and day=?", (DAY,))[0]
    rec = get(out, "select avg(imb5_last) from ob_feat_5m where market='KRW-A'")[0][0]
    ok.append(("T4b 일 요약 재계산 일치", abs(summ[0] - rec) <= 1, (summ[0], rec)))

    passed = sum(1 for _, o, *_ in ok if o)
    for name, o, *rest in ok:
        print(("PASS " if o else "FAIL ") + name + "  " + str(rest))
    print("%d/%d PASS" % (passed, len(ok)))
    return 0 if passed == len(ok) else 1


if __name__ == "__main__":
    sys.exit(main())
