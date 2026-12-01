#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P78 격리 비거래 Shadow — 동결 버전(freeze) + 1분봉 tick 평가/정산(settle).

경계
  · 실주문·실거래 없음. 시장 1분봉 DB는 `mode=ro` 읽기 전용. 수집기·운영파일 수정 0.
  · 자기 상태는 `research/.p78_work/shadow/`(또는 --state) 안에만 쓴다.
  · 예약 미등록 상태: 이 스크립트는 `scheduled-actions/`에 아무것도 등록하지 않는다(초안만 준비).
  · 봉 수신 증명: bar_receipts 의 (종목, 봉시각) 수신시각이 있어야 신호를 확정한다(P70 재활용).

CLI
  python3 p78_shadow.py freeze  --markets UP,KR,US
  python3 p78_shadow.py tick    --markets UP --dry-run
  python3 p78_shadow.py tick    --markets UP,KR,US           # 자기 DB에 기록(연구용)
  python3 p78_shadow.py status
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import datetime

import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p78_common as C

BASE = "<WORKSPACE>/research/.p78_work"
OUT = f"{BASE}/out"
STATE = f"{BASE}/shadow"
VER_DIR = f"{STATE}/versions"
DB = f"{STATE}/p78_shadow.db"
LOOKBACK = 520
NOW_BAR_LAG = 60


def ensure_db(path=DB):
    con = sqlite3.connect(path)
    con.executescript("""
    CREATE TABLE IF NOT EXISTS ticks(tick_id TEXT PRIMARY KEY, run_at TEXT, market TEXT,
      n_symbols INTEGER, n_bars INTEGER, n_candidates INTEGER, n_signals INTEGER,
      n_blocked_receipt INTEGER, n_open_settled INTEGER, errors TEXT, elapsed_ms REAL);
    CREATE TABLE IF NOT EXISTS signals(sig_id TEXT PRIMARY KEY, version TEXT, market TEXT, symbol TEXT,
      decision_ts INTEGER, avail_ts INTEGER, receipt_at INTEGER, score REAL, threshold REAL,
      pattern TEXT, entry_plan_ts INTEGER, entry_ts INTEGER, entry_px REAL, entry_delay_sec INTEGER,
      status TEXT, created_at TEXT);
    CREATE TABLE IF NOT EXISTS exits(sig_id TEXT PRIMARY KEY, exit_ts INTEGER, exit_px REAL,
      reason TEXT, net_pct REAL, net_after_cost REAL, hold_min REAL, ambiguous INTEGER, settled_at TEXT);
    """)
    con.commit()
    return con


def freeze(markets):
    os.makedirs(VER_DIR, exist_ok=True)
    res = {}
    for m in markets:
        tag = f"{m}_full" if m in ("UP", "KR") else f"{m}_regular"
        smp = np.load(f"{OUT}/sample_{tag}.npz")
        cols = list(smp["cols"])
        X = np.column_stack([smp[c] for c in cols]).astype(np.float64)
        meta = smp["meta"]
        tr = meta[:, 4] == 1
        y = (meta[:, 2] >= 2.0).astype(int)
        ok = np.isfinite(meta[:, 2])
        med = np.nanmedian(np.where(tr[:, None], X, np.nan), axis=0)
        med = np.where(np.isfinite(med), med, 0.0)
        sc = StandardScaler().fit(np.where(np.isfinite(X[tr]), X[tr], med))
        lr = LogisticRegression(max_iter=3000, C=0.5).fit(
            sc.transform(np.where(np.isfinite(X[tr & ok]), X[tr & ok], med)), y[tr & ok])
        # 임계값: 학습구간 **패턴 후보** 점수의 q80 (사후 정렬 아님)
        import polars as pl
        df = C.read_signals(tag, OUT).filter(pl.col("family") == "pattern")
        tr_rows = df.filter(pl.col("is_train") == 1).select([c for c in cols if c in df.columns]).to_dicts()
        Xc = np.column_stack([np.array([np.nan if r.get(c) is None else r[c] for r in tr_rows], float) for c in cols])
        p = lr.predict_proba(sc.transform(np.where(np.isfinite(Xc), Xc, med)))[:, 1]
        thr = float(np.quantile(p, 0.80))
        ver = dict(version=f"P78_{m}_PATTERN_LRQ80_V1", market=m, mode=("full" if m in ("UP", "KR") else "regular"),
                   created_kst=datetime.now(C.KST).strftime("%Y-%m-%d %H:%M:%S"),
                   features=cols, coef=[float(x) for x in lr.coef_[0]], intercept=float(lr.intercept_[0]),
                   mean=[float(x) for x in sc.mean_], scale=[float(x) for x in sc.scale_],
                   impute=[float(x) for x in med], threshold=thr,
                   patterns=list(C.PATTERNS), exit_rule=C.PRIMARY_RULE, cost_pct=C.MARKETS[m]["cost"] * 100.0,
                   slots=3, cooldown_sec=3600,
                   note="가중치·평균·표준편차·대체값·임계값 모두 동결. 이후 변경은 새 버전으로만.",
                   fit_window=dict(split_date=None, source=f"sample_{tag}.npz 학습구간"))
        pp = f"{VER_DIR}/{ver['version']}.json"
        json.dump(ver, open(pp, "w"), ensure_ascii=False, indent=1)
        res[m] = dict(path=pp, version=ver["version"], threshold=round(thr, 5), n_train=int(tr.sum()))
        print(f"  freeze {m}: thr={thr:.5f} → {pp}")
    return res


def load_version(m):
    fs = sorted(f for f in os.listdir(VER_DIR) if f.startswith(f"P78_{m}_"))
    if not fs:
        raise SystemExit(f"동결 버전 없음: {m}")
    return json.load(open(f"{VER_DIR}/{fs[-1]}"))


def recent_bars(market, mode, now_ts=None):
    """최근 LOOKBACK봉 + 수신 영수증. 읽기 전용."""
    cfg = C.MARKETS[market]
    now_ts = int(time.time()) if now_ts is None else now_ts
    con = C.ro(cfg["db"])
    syms = [r[0] for r in con.execute(f"SELECT DISTINCT {cfg['key']} FROM candles_1m")]
    store, rc = {}, {}
    cut = now_ts - NOW_BAR_LAG
    fresh_cut = now_ts - 1800            # 마지막 봉이 30분보다 오래됐으면 휴장·정지로 보고 제외
    for s in syms:
        rows = con.execute(
            f"SELECT ts_utc,open,high,low,close,volume FROM candles_1m WHERE {cfg['key']}=? "
            f"ORDER BY ts_utc DESC LIMIT ?", (s, LOOKBACK)).fetchall()
        if len(rows) < C.MIN_HIST + 2:
            continue
        rows = rows[::-1]
        ts = np.array([C.parse_ts(r[0], cfg["ts_kind"]) for r in rows], np.int64)
        keep = ts <= cut
        if keep.sum() < C.MIN_HIST + 2:
            continue
        d = dict(ts=ts[keep], o=np.array([r[1] for r in rows], float)[keep],
                 h=np.array([r[2] for r in rows], float)[keep], l=np.array([r[3] for r in rows], float)[keep],
                 c=np.array([r[4] for r in rows], float)[keep], v=np.array([r[5] for r in rows], float)[keep])
        sm, mins = C.session_mask(d["ts"], market, mode)
        if sm.sum() < C.MIN_HIST + 2:
            continue
        if d["ts"][-1] < fresh_cut:
            continue
        d = {k: v[sm] for k, v in d.items()}
        d["mins"], d["days"] = mins[sm], C.day_index(d["ts"], market)
        store[s] = d
        for (bt, ra) in con.execute(
                f"SELECT bar_ts,received_at FROM bar_receipts WHERE {('market' if market=='UP' else 'symbol')}=? "
                f"AND bar_ts>=? ORDER BY bar_ts", (s, int(d["ts"][-3]))):
            rc[(s, int(bt))] = int(ra)
    con.close()
    return store, rc


def tick(markets, dry_run=False, now_ts=None, verbose=True):
    os.makedirs(STATE, exist_ok=True)
    con = None if dry_run else ensure_db()
    out = []
    for m in markets:
        t0 = time.time()
        ver = load_version(m)
        market, mode = ver["market"], ver["mode"]
        store, rc = recent_bars(market, mode, now_ts)
        if len(store) < 5:
            rec = dict(tick_id=f"tk-{datetime.now(C.KST).strftime('%Y%m%dT%H%M%S')}-{m}", market=m,
                       version=ver["version"], n_symbols=len(store), n_bars=0, n_pattern_candidates=0,
                       n_signals=0, n_blocked_receipt=0, n_settled=0, elapsed_ms=0.0,
                       note="세션 종료·데이터 신선도 미달로 평가 없음(정상)", dry_run=dry_run)
            out.append(rec)
            if verbose:
                print(json.dumps(rec, ensure_ascii=False))
            continue
        idx = C.market_index(store)
        look = C.MktLookup(idx)
        w = np.array(ver["coef"]); mu = np.array(ver["mean"]); sd = np.array(ver["scale"])
        imp = np.array(ver["impute"]); cols = ver["features"]
        sigs, blocked, cand, nbars = [], 0, 0, 0
        for s, d in store.items():
            f = C.features(d)
            m30, m60 = look.at(d["ts"])
            f["mkt_med30"] = m30; f["mkt_med60"] = m60; f["rel30"] = f["ret_30"] - m30
            nbars += d["c"].size
            i = d["c"].size - 1
            if i < C.MIN_HIST or not np.isfinite(f["turnover_60"][i]):
                continue
            masks = C.pattern_masks(f, d["c"], C.MARKETS[market]["turnover_floor"], None)
            hit = [p for p, mk in masks.items() if mk[i]]
            if not hit:
                continue
            cand += 1
            x = np.array([np.nan if not np.isfinite(f[c][i]) else f[c][i] for c in cols])
            z = np.where(np.isfinite(x), x, imp)
            p = float(1 / (1 + np.exp(-(np.dot(w, (z - mu) / sd) + ver.get("intercept", 0.0)))))
            if p < ver["threshold"]:
                continue
            bar_ts = int(d["ts"][i])
            ra = rc.get((s, bar_ts))
            if ra is None:
                blocked += 1
                continue
            sigs.append(dict(version=ver["version"], market=market, symbol=s, decision_ts=bar_ts,
                             avail_ts=bar_ts + 60, receipt_at=ra, score=round(p, 5),
                             threshold=ver["threshold"], pattern=hit[0],
                             entry_plan_ts=bar_ts + 60, status="PENDING_ENTRY"))
        # 정산(열린 신호 → 다음 봉 시가 진입, TP/SL/시간 청산)
        settled = 0
        if con is not None:
            for row in con.execute("SELECT sig_id,market,symbol,decision_ts,entry_px FROM signals WHERE status='PENDING_ENTRY'").fetchall():
                sig_id, mk2, sym, dts, epx = row
                d = store.get(sym)
                if d is None:
                    continue
                k = int(np.searchsorted(d["ts"], dts + 60))
                if k >= d["c"].size:
                    continue
                e_ts, e_px = int(d["ts"][k]), float(d["o"][k])
                ex = C.exits(d["ts"], d["h"], d["l"], d["c"], k - 1, e_ts, e_px, None,
                             int(d["ts"][-1] + 60), 1.0)[C.PRIMARY_RULE]
                con.execute("UPDATE signals SET entry_ts=?,entry_px=?,entry_delay_sec=?,status='OPEN' WHERE sig_id=?",
                            (e_ts, e_px, e_ts - (dts + 60), sig_id))
                if np.isfinite(ex["net"]):
                    con.execute("INSERT OR REPLACE INTO exits VALUES (?,?,?,?,?,?,?,?,?)",
                                (sig_id, int(ex["exit_ts"]), float(e_px), ex["reason"], float(ex["net"]),
                                 float(ex["net"]) - ver["cost_pct"], float(ex["hold_min"]),
                                 int(bool(ex.get("ambiguous"))), datetime.now(C.KST).strftime("%Y-%m-%d %H:%M:%S")))
                    con.execute("UPDATE signals SET status='SETTLED' WHERE sig_id=?", (sig_id,))
                    settled += 1
            con.commit()
        tick_id = f"tk-{datetime.now(C.KST).strftime('%Y%m%dT%H%M%S')}-{m}"
        if con is not None:
            for s in sigs:
                sig_id = f"{s['version']}|{s['market']}|{s['symbol']}|{s['decision_ts']}"
                con.execute("INSERT OR IGNORE INTO signals VALUES (?,?,?,?,?,?,?,?,?,?,?,NULL,NULL,NULL,?,?)",
                            (sig_id, s["version"], s["market"], s["symbol"], s["decision_ts"], s["avail_ts"],
                             s["receipt_at"], s["score"], s["threshold"], s["pattern"], s["entry_plan_ts"],
                             s["status"], datetime.now(C.KST).strftime("%Y-%m-%d %H:%M:%S")))
            con.execute("INSERT OR REPLACE INTO ticks VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (tick_id, datetime.now(C.KST).strftime("%Y-%m-%d %H:%M:%S"), m, len(store), nbars,
                         cand, len(sigs), blocked, settled, "", round((time.time() - t0) * 1000, 1)))
            con.commit()
        rec = dict(tick_id=tick_id, market=m, version=ver["version"], n_symbols=len(store), n_bars=nbars,
                   n_pattern_candidates=cand, n_signals=len(sigs), n_blocked_receipt=blocked,
                   n_settled=settled, elapsed_ms=round((time.time() - t0) * 1000, 1),
                   signals=[{k: s[k] for k in ("symbol", "decision_ts", "score", "pattern", "receipt_at")} for s in sigs[:10]],
                   dry_run=dry_run)
        out.append(rec)
        if verbose:
            print(json.dumps(rec, ensure_ascii=False))
    if con is not None:
        con.close()
    return out


def status():
    con = ensure_db()
    rows = con.execute("SELECT market,status,COUNT(*) FROM signals GROUP BY market,status").fetchall()
    ex = con.execute("SELECT COUNT(*),AVG(net_pct),AVG(net_after_cost),SUM(ambiguous) FROM exits").fetchone()
    tk = con.execute("SELECT market,COUNT(*),MAX(run_at) FROM ticks GROUP BY market").fetchall()
    con.close()
    d = dict(signals=rows, exits=dict(n=ex[0], mean_gross=ex[1], mean_net=ex[2], ambiguous=ex[3]), ticks=tk)
    print(json.dumps(d, ensure_ascii=False, indent=1))
    return d


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["freeze", "tick", "status"])
    ap.add_argument("--markets", default="UP")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--state", default=None)
    a = ap.parse_args()
    if a.state:
        # --state 는 원장·로그 위치만 바꾼다. 동결 버전 경로는 고정(버전 위조 방지).
        STATE = a.state; DB = f"{STATE}/p78_shadow.db"
    mk = [x.strip() for x in a.markets.split(",") if x.strip()]
    if a.cmd == "freeze":
        json.dump(freeze(mk), open(f"{STATE}/freeze_result.json", "w"), ensure_ascii=False, indent=1)
    elif a.cmd == "tick":
        tick(mk, dry_run=a.dry_run)
    else:
        status()
