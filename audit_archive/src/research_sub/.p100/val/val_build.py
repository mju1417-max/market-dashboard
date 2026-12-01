#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p100 — 3시장 1분봉 밀집 격자 빌더 (읽기 전용).

목적: 종목 간 선도-후행 검증에 필요한 (분 격자 × 유니버스) 밀집 행렬.
  · 격자: KR·US 정규장(391분), UP 24시간(1440분)
  · 값: close/high/low/거래대금(tv=close*volume)/체결여부
  · 유니버스: **첫 3거래일** 일별 거래대금 중앙값으로 사전 고정(이후 lookahead 없음)
  · 중복 키: 낮은 우선순위 파트부터 읽고 라이브를 마지막에 덮어써 '라이브 우선' 규칙 준수

경계: 모든 DB mode=ro. 쓰기·예약·원장 접근 없음.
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

OUT = os.path.join(WS, "research", ".p100", "val")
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


def connect(mkt):
    cfg = SPEC[mkt]
    if mkt == "UP":
        man = json.load(open(cfg["man"]))
        con = sqlite3.connect(f"file:{cfg['db']}?mode=ro", uri=True, timeout=60)
        for i, p in enumerate(man["parts"]):
            con.execute(f"ATTACH DATABASE ? AS h{i}",
                        (f"file:{os.path.join(os.path.dirname(cfg['db']), 'archive', p)}?mode=ro",))
        con.execute("PRAGMA busy_timeout=60000")
        return con, [f"h{i}" for i in range(len(man["parts"]) - 1, -1, -1)] + ["main"]
    if mkt == "KR":
        import kr_history as KH
        parts = KH.archive_files()
        return KH.connect_kr(), [f"h{i}" for i in range(len(parts) - 1, -1, -1)] + ["main"]
    import us_history as UH
    parts = UH.history_files()
    return UH.connect_us(), [f"h{i}" for i in range(len(parts) - 1, -1, -1)] + ["main"]


def ts_expr(mkt, alias):
    return "CAST(strftime('%s', ts_utc) AS INTEGER)" if (mkt == "UP" and alias == "main") else "ts_utc"


def sym_expr(mkt):
    return "market" if mkt == "UP" else "symbol"


def build(mkt):
    t0 = time.time()
    cfg = SPEC[mkt]
    con, order = connect(mkt)
    log(f"[{mkt}] 소스 {order}")

    # 1) 종목×일 거래대금 → 첫 PICK_DAYS일 중앙값으로 유니버스 고정
    agg = []
    for alias in order:
        q = (f"select {sym_expr(mkt)} as symbol, {ts_expr(mkt, alias)}/86400 as day, sum(close*volume) as tv "
             f"from {alias}.candles_1m group by {sym_expr(mkt)}, day")
        agg.append(pd.read_sql_query(q, con))
    tv_all = pd.concat(agg, ignore_index=True)
    del agg
    # 파트 중복(symbol,day)는 최댓값으로 접는다(이중합산 방지)
    tv_all = tv_all.groupby(["symbol", "day"], as_index=False)["tv"].max()
    days = np.sort(tv_all["day"].unique()).astype(np.int64)
    pick = set(days[:PICK_DAYS].tolist())
    tvp = tv_all[tv_all["day"].isin(pick)]
    med = tvp.groupby("symbol")["tv"].median()
    uni = sorted(med[med >= cfg["tv_min"]].index.astype(str).tolist())
    del tv_all, tvp, med

    day_of = {int(d): i for i, d in enumerate(days)}
    T, S = len(days) * cfg["nslot"], len(uni)
    sidx = {s: j for j, s in enumerate(uni)}
    C = np.full((T, S), np.nan, np.float32)
    H = np.full((T, S), np.nan, np.float32)
    L = np.full((T, S), np.nan, np.float32)
    V = np.zeros((T, S), np.float32)
    K = np.zeros((T, S), bool)
    log(f"[{mkt}] 유니버스 {S}종목 · 격자 {T:,} ({len(days)}일×{cfg['nslot']})")

    # 2) 낮은 우선순위 → 라이브 순 덮어쓰기
    for alias in order:
        t1, n = time.time(), 0
        q = (f"select {sym_expr(mkt)} as symbol, {ts_expr(mkt, alias)} as ts, high, low, close, volume "
             f"from {alias}.candles_1m")
        for ch in pd.read_sql_query(q, con, chunksize=1_000_000):
            n += len(ch)
            ts = ch["ts"].to_numpy(np.int64)
            dint, tod = OE.day_tod("UP" if mkt == "UP" else mkt, ts)
            di = np.array([day_of.get(int(x), -1) for x in dint], np.int64) if mkt != "UP" else \
                 np.searchsorted(days, dint)
            if mkt == "UP":
                ok = (di < len(days)) & (days[np.minimum(di, len(days) - 1)] == dint)
            else:
                ok = di >= 0
            slot = tod.astype(np.int64) - cfg["t0"]
            ok &= (slot >= 0) & (slot < cfg["nslot"])
            col = np.array([sidx.get(s, -1) for s in ch["symbol"].astype(str).to_numpy()], np.int64)
            ok &= col >= 0
            cl = ch["close"].to_numpy(float)
            ok &= cl >= cfg["price_min"]
            pos = (di * cfg["nslot"] + slot)[ok]
            cc = col[ok]
            clf = cl[ok].astype(np.float32)
            C[pos, cc] = clf
            H[pos, cc] = ch["high"].to_numpy(np.float32)[ok]
            L[pos, cc] = ch["low"].to_numpy(np.float32)[ok]
            V[pos, cc] = clf * ch["volume"].to_numpy(np.float32)[ok]
            K[pos, cc] = True
            del ch
        log(f"[{mkt}]  {alias}: {n:,}행 ({time.time()-t1:.0f}s)")
    con.close()

    idx = np.tile(np.arange(cfg["nslot"]), len(days)) + cfg["t0"]
    ts_grid = np.repeat(days * 86400, cfg["nslot"]) + idx * 60
    day_grid = np.repeat(days, cfg["nslot"])
    np.savez_compressed(os.path.join(OUT, f"grid_{mkt}.npz"),
                        days=days, ts=ts_grid, dint=day_grid, tod=idx.astype(np.int16),
                        close=C, high=H, low=L, tv=V, keep=K, symbols=np.array(uni),
                        nslot=cfg["nslot"], t0=cfg["t0"])
    meta_p = os.path.join(OUT, "build_meta.json")
    meta = json.load(open(meta_p)) if os.path.exists(meta_p) else {}
    meta[mkt] = dict(symbols=S, rows=int(T), days=int(len(days)), first_day=int(days[0]), last_day=int(days[-1]),
                     tv_min=cfg["tv_min"], price_min=cfg["price_min"], cost_rt=cfg["cost_rt"],
                     nslot=cfg["nslot"], t0=cfg["t0"], fill_ratio=round(float(K.mean()), 4),
                     pick_days=[int(x) for x in sorted(pick)], seconds=round(time.time() - t0, 1))
    json.dump(meta, open(meta_p, "w"), ensure_ascii=False, indent=1)
    log(f"[{mkt}] 완료 · 채움률 {meta[mkt]['fill_ratio']} · {meta[mkt]['seconds']}s")


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["UP"]):
        build(m)
