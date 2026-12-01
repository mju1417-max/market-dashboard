#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p100 — 3시장 1분봉 밀집 격자 빌더 (읽기 전용, 2-pass).

pass1: 전 종목 close/tv/체결여부 → 첫 3거래일 거래대금으로 유니버스 고정
pass2: 유니버스 종목만 high/low 적재
경계: DB mode=ro, temp_store=MEMORY(파일 512MiB 상한 회피), 쓰기·예약·원장 접근 없음.
산출: research/.p100/grid_{MKT}.npz + build_meta.json
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time

os.environ.setdefault("TMPDIR", "<WORKSPACE>/.sqltmp")
os.environ.setdefault("SQLITE_TMPDIR", "<WORKSPACE>/.sqltmp")
os.makedirs("<WORKSPACE>/.sqltmp", exist_ok=True)

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
sys.path.insert(0, os.path.join(WS, "research"))
import online_evaluator as OE  # noqa: E402

OUT = os.path.join(WS, "research", ".p100")
PICK_DAYS = 3

SPEC = {
    "UP": dict(nslot=1440, t0=0, tv_min=1e8, price_min=10.0, cost_rt=0.1999,
               db=os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db"),
               man=os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "archive", "up_history_manifest.json")),
    "KR": dict(nslot=391, t0=540, tv_min=3e9, price_min=1000.0, cost_rt=0.2999, db=None, man=None),
    "US": dict(nslot=391, t0=570, tv_min=1e7, price_min=1.0, cost_rt=0.1999, db=None, man=None),
}


def log(*a):
    print(*a, flush=True)


def base(mkt):
    return "UP" if mkt.startswith("UP") else mkt


def connect(mkt):
    cfg = SPEC[mkt]
    if base(mkt) == "UP":
        man = json.load(open(cfg["man"]))
        con = sqlite3.connect(f"file:{cfg['db']}?mode=ro", uri=True, timeout=60)
        for i, p in enumerate(man["parts"]):
            con.execute(f"ATTACH DATABASE ? AS h{i}",
                        (f"file:{os.path.join(os.path.dirname(cfg['db']), 'archive', p)}?mode=ro",))
        con.execute("PRAGMA busy_timeout=60000")
        order = [f"h{i}" for i in range(len(man["parts"]) - 1, -1, -1)] + ["main"]
    elif base(mkt) == "KR":
        import kr_history as KH
        parts = KH.archive_files()
        con = KH.connect_kr()
        order = [f"h{i}" for i in range(len(parts) - 1, -1, -1)] + ["main"]
    else:
        import us_history as UH
        parts = UH.history_files()
        con = UH.connect_us()
        order = [f"hist{i}" for i in range(len(parts) - 1, -1, -1)] + ["main"]
    con.execute("PRAGMA temp_store=MEMORY")   # 파일 상한 512MiB 회피(임시뷰는 쓰지 않음)
    return con, order


def ts_expr(mkt):
    return "CAST(strftime('%s', ts_utc) AS INTEGER)" if base(mkt) == "UP" else "ts_utc"


def sym_expr(mkt):
    return "market" if base(mkt) == "UP" else "symbol"


def chunks(con, mkt, alias, cols):
    q = (f"select {sym_expr(mkt)} as symbol, {ts_expr(mkt)} as ts, {cols} from {alias}.candles_1m")
    yield from pd.read_sql_query(q, con, chunksize=800_000)


def build(mkt):
    t0 = time.time()
    cfg = SPEC[mkt]
    con, order = connect(mkt)
    log(f"[{mkt}] 소스 {order}")

    syms = set()
    for alias in order:
        for r in con.execute(f"select distinct {sym_expr(mkt)} from {alias}.candles_1m"):
            syms.add(str(r[0]))
    syms = sorted(syms)
    sidx = {s: j for j, s in enumerate(syms)}
    S = len(syms)

    days = set()
    for alias in order:
        for r in con.execute(f"select distinct {ts_expr(mkt)}/86400 from {alias}.candles_1m"):
            days.add(int(r[0]))
    days = np.array(sorted(days), np.int64)
    day_of = {int(d): i for i, d in enumerate(days)}
    T, NS, T0 = len(days) * cfg["nslot"], cfg["nslot"], cfg["t0"]
    log(f"[{mkt}] 전체 {S}종목 · 격자 {T:,} ({len(days)}일×{NS})")

    C = np.full((T, S), np.nan, np.float32)
    V = np.zeros((T, S), np.float32)
    K = np.zeros((T, S), bool)

    for alias in order:
        t1, n = time.time(), 0
        for ch in chunks(con, mkt, alias, "close, volume"):
            n += len(ch)
            ts = ch["ts"].to_numpy(np.int64)
            dint, tod = OE.day_tod(base(mkt), ts)
            if base(mkt) == "UP":
                di = np.searchsorted(days, dint)
                ok = (di < len(days)) & (days[np.minimum(di, len(days) - 1)] == dint)
            else:
                di = np.array([day_of.get(int(x), -1) for x in dint], np.int64)
                ok = di >= 0
            slot = tod.astype(np.int64) - T0
            ok &= (slot >= 0) & (slot < NS)
            col = np.array([sidx.get(s, -1) for s in ch["symbol"].astype(str).to_numpy()], np.int64)
            ok &= col >= 0
            cl = ch["close"].to_numpy(float)
            ok &= cl >= cfg["price_min"]
            pos = (di * NS + slot)[ok]
            cc = col[ok]
            clf = cl[ok].astype(np.float32)
            C[pos, cc] = clf
            V[pos, cc] = clf * ch["volume"].to_numpy(np.float32)[ok]
            K[pos, cc] = True
            del ch
        log(f"[{mkt}]  pass1 {alias}: {n:,}행 ({time.time()-t1:.0f}s)")

    # 유니버스: 첫 PICK_DAYS일 일 거래대금 중앙값
    pick = days[:PICK_DAYS]
    pk = np.isin(np.repeat(days, NS), pick)
    tv_first = np.nansum(np.where(pk[:, None], V, 0.0), axis=0) / float(PICK_DAYS)
    uni = [syms[j] for j in np.flatnonzero(tv_first >= cfg["tv_min"])]
    ucol = np.array([sidx[s] for s in uni], np.int64)
    log(f"[{mkt}] 유니버스 {len(uni)}종목 (거래대금 중앙값 ≥ {cfg['tv_min']:,.0f})")

    H = np.full((T, len(uni)), np.nan, np.float32)
    L = np.full((T, len(uni)), np.nan, np.float32)
    umap = np.full(S, -1, np.int64)
    umap[ucol] = np.arange(len(uni))
    for alias in order:
        t1, n = time.time(), 0
        for ch in chunks(con, mkt, alias, "high, low, close"):
            n += len(ch)
            ts = ch["ts"].to_numpy(np.int64)
            dint, tod = OE.day_tod(base(mkt), ts)
            if base(mkt) == "UP":
                di = np.searchsorted(days, dint)
                ok = (di < len(days)) & (days[np.minimum(di, len(days) - 1)] == dint)
            else:
                di = np.array([day_of.get(int(x), -1) for x in dint], np.int64)
                ok = di >= 0
            slot = tod.astype(np.int64) - T0
            ok &= (slot >= 0) & (slot < NS)
            col = np.array([umap[sidx.get(s, -1)] if sidx.get(s, -1) >= 0 else -1
                            for s in ch["symbol"].astype(str).to_numpy()], np.int64)
            ok &= col >= 0
            ok &= ch["close"].to_numpy(float) >= cfg["price_min"]
            pos = (di * NS + slot)[ok]
            cc = col[ok]
            H[pos, cc] = ch["high"].to_numpy(np.float32)[ok]
            L[pos, cc] = ch["low"].to_numpy(np.float32)[ok]
            del ch
        log(f"[{mkt}]  pass2 {alias}: {n:,}행 ({time.time()-t1:.0f}s)")
    con.close()

    Cs, Vs, Ks = C[:, ucol], V[:, ucol], K[:, ucol]
    del C, V, K
    idx = np.tile(np.arange(NS), len(days)) + T0
    np.savez_compressed(os.path.join(OUT, f"grid_{mkt}.npz"),
                        days=days, dint=np.repeat(days, NS), tod=idx.astype(np.int16),
                        ts=np.repeat(days * 86400, NS) + idx * 60,
                        close=Cs, high=H, low=L, tv=Vs, keep=Ks,
                        symbols=np.array(uni), nslot=NS, t0=T0)
    meta_p = os.path.join(OUT, "build_meta.json")
    meta = json.load(open(meta_p)) if os.path.exists(meta_p) else {}
    meta[mkt] = dict(symbols=len(uni), rows=int(T), days=int(len(days)), first_day=int(days[0]),
                     last_day=int(days[-1]), tv_min=cfg["tv_min"], price_min=cfg["price_min"],
                     cost_rt=cfg["cost_rt"], nslot=NS, t0=T0, fill_ratio=round(float(Ks.mean()), 4),
                     pick_days=[int(x) for x in pick], seconds=round(time.time() - t0, 1))
    json.dump(meta, open(meta_p, "w"), ensure_ascii=False, indent=1)
    log(f"[{mkt}] 완료 · 채움률 {meta[mkt]['fill_ratio']} · {meta[mkt]['seconds']}s")


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["UP"]):
        build(m)
