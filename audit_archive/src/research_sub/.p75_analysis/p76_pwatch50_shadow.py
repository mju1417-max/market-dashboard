#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P76_PWATCH50_SHADOW — 비거래·격리 Shadow 파이프라인 (P75 분석 산출).

목적
  기존 동결 전략은 그대로 두고, "GEN3 신호 중 동결 WATCH 확률 p_watch ≥ 0.1022(DEV 중앙)만
  남기면 경제성이 개선되는가"를 **미래 데이터에서** 계속 측정한다.
  추가로 P75에서 드러난 '09~13시 KST 손실 구간 배제(B3a)' 가설도 같은 원장에 병기한다.

경계(불변)
  · 거래 0 · 주문 0 · 기존 운영 원장/예약/동결전략/수집기 **읽기 전용**.
  · 쓰기 경로는 이 파일의 산출물(`research/.p75_analysis/p76_shadow.db`, `p76_shadow_run.json`) 뿐.
  · 원장은 append-only(이미 평가한 trade_id 재평가 금지) — 미래 데이터만 늘어난다.

사용
  python3 p76_pwatch50_shadow.py            # 1회 평가(예약 실행용)
  python3 p76_pwatch50_shadow.py --report   # 현재 원장 요약만
"""
from __future__ import annotations
import argparse, hashlib, json, os, sqlite3, sys
from datetime import datetime, timezone, timedelta
import numpy as np

ROOT = "<WORKSPACE>"
HERE = f"{ROOT}/research/.p75_analysis"
OUT_DB = f"{HERE}/p76_shadow.db"
RUN_JSON = f"{HERE}/p76_shadow_run.json"
UP_DB = f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
LEDGER = f"{ROOT}/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"
FROZEN = f"{ROOT}/research/.p61_track_a/frozen_watch_p61.json"
KST = timezone(timedelta(hours=9))
TICK = 300
PWATCH_THR = 0.1022          # DEV 중앙값(p62 사전 정의)
COST_LIGHT = 0.2             # 원장 기록 비용(%)
COST_FULL = 1.0              # 보수 비용(%)
VERSION = "P76_PWATCH50_SHADOW-v1"


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True); c.execute("PRAGMA query_only=ON"); return c


def sha_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for ch in iter(lambda: f.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


# ── 특징(동결 p61/p62 정의 그대로) ───────────────────────────────
def rmean(a, k):
    o = np.full(len(a), np.nan)
    if len(a) >= k:
        cs = np.concatenate([[0.0], np.cumsum(a)]); o[k - 1:] = (cs[k:] - cs[:-k]) / k
    return o


def rsum(a, k):
    o = np.full(len(a), np.nan)
    if len(a) >= k:
        cs = np.concatenate([[0.0], np.cumsum(a)]); o[k - 1:] = cs[k:] - cs[:-k]
    return o


def rstd(a, k):
    m, m2 = rmean(a, k), rmean(a * a, k)
    return np.sqrt(np.maximum(m2 - m * m, 0.0))


def rmax(a, k):
    o = np.full(len(a), np.nan)
    if len(a) >= k:
        o[k - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    return o


def rmin(a, k):
    o = np.full(len(a), np.nan)
    if len(a) >= k:
        o[k - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    return o


def shift(a, k):
    o = np.full(len(a), np.nan)
    if k < len(a):
        o[k:] = a[:-k]
    return o


def features(gt, go, gh, gl, gc, gv, has):
    n = len(gc); eps = 1e-12
    ret = lambda k: np.concatenate([np.full(k, np.nan), gc[k:] / np.maximum(gc[:-k], eps) - 1.0]) if k < n else np.full(n, np.nan)
    lr = np.zeros(n); lr[1:] = np.log(np.maximum(gc[1:], eps) / np.maximum(gc[:-1], eps))
    vol15, vol60 = rstd(lr, 15), rstd(lr, 60)
    tv = gc * gv
    tv5, tv60 = rsum(tv, 5), rsum(tv, 60)
    tvx = np.where(tv60 / 12.0 > 1e-6, tv5 / np.maximum(tv60 / 12.0, 1e-9), np.nan)
    h15, h30, h60, h120 = rmax(gh, 15), rmax(gh, 30), rmax(gh, 60), rmax(gh, 120)
    l5, l10, l15, l30, l60, l120 = rmin(gl, 5), rmin(gl, 10), rmin(gl, 15), rmin(gl, 30), rmin(gl, 60), rmin(gl, 120)
    rng15, rng30 = (h15 - l15) / np.maximum(gc, eps), (h30 - l30) / np.maximum(gc, eps)
    rng60, rng120 = (h60 - l60) / np.maximum(gc, eps), (h120 - l120) / np.maximum(gc, eps)
    comp = np.where(rng120 > 1e-6, rng15 / np.maximum(rng120, 1e-9), np.nan)
    idx = np.arange(n)
    hl15 = np.where(idx >= 9, (l5 > shift(l5, 5)).astype(float), np.nan)
    l10p1, l10p2 = shift(l10, 10), shift(l10, 20)
    hl30 = np.where(idx >= 29, (l10 > l10p1).astype(float) + (l10p1 > l10p2).astype(float), np.nan)
    ma5, ma20 = rmean(gc, 5), rmean(gc, 20)
    return {"r5": ret(5), "r15": ret(15), "r30": ret(30), "r60": ret(60), "tvx": tvx,
            "ltv60": np.log1p(np.maximum(tv60, 0)),
            "volx": np.where(vol60 > 1e-9, vol15 / np.maximum(vol60, 1e-12), np.nan),
            "rng15": rng15, "rng30": rng30, "rng60": rng60, "comp": comp,
            "disthi60": gc / np.maximum(h60, eps) - 1.0, "disthi120": gc / np.maximum(h120, eps) - 1.0,
            "hl15": hl15, "hl30": hl30, "supdist30": gc / np.maximum(l30, eps) - 1.0,
            "ma_ratio": ma5 / np.maximum(ma20, eps) - 1.0,
            "ma20slope15": ma20 / np.maximum(shift(ma20, 15), eps) - 1.0,
            "brk30": gc / np.maximum(shift(h30, 1), eps) - 1.0,
            "fill60": rmean(has.astype(float), 60), "vol60": vol60}


def ensure_db(con):
    con.executescript("""
    CREATE TABLE IF NOT EXISTS shadow_eval(
      trade_id TEXT PRIMARY KEY, track TEXT, symbol TEXT, signal_epoch INTEGER,
      hour_kst INTEGER, p_watch REAL, pass_pwatch INTEGER, pass_hour INTEGER,
      pnl REAL, pnl_cons REAL, ledger_label TEXT, evaluated_at TEXT, src_sha TEXT);
    CREATE TABLE IF NOT EXISTS runs(
      run_id TEXT PRIMARY KEY, at TEXT, n_new INTEGER, n_total INTEGER, version TEXT, code_sha TEXT, note TEXT);
    """)


def collect_and_join(con):
    """원장에서 미평가 체결을 가져와 p_watch 를 계산해 append."""
    done = {r[0] for r in con.execute("select trade_id from shadow_eval")}
    d = json.load(open(LEDGER))
    todo = []
    for c in d.get("closed", []):
        if c.get("pnl_pct") is None or c.get("signal_bar_epoch") is None:
            continue
        tid = c.get("id")
        if not tid or tid in done:
            continue
        todo.append(c)
    if not todo:
        return 0
    wm = json.load(open(FROZEN)); fin = wm["models"]["FINAL"]; feats = wm["features"]
    w = np.asarray(fin["w"], float); mu = np.asarray(fin["mu"], float); sd = np.asarray(fin["sd"], float)
    need = {}
    for c in todo:
        need.setdefault(c["symbol"], set()).add(int(c["signal_bar_epoch"]) // TICK * TICK)
    up = ro(UP_DB); cache = {}
    tick_feat = {}
    for sym, ticks in need.items():
        rr = up.execute("select ts_utc,open,high,low,close,volume from candles_1m where market=? order by ts_utc", (sym,)).fetchall()
        if not rr:
            continue
        t = np.array([int(datetime.strptime(x[0][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()) for x in rr], np.int64)
        o = np.array([x[1] for x in rr], float); h = np.array([x[2] for x in rr], float)
        l = np.array([x[3] for x in rr], float); cl = np.array([x[4] for x in rr], float); v = np.array([x[5] for x in rr], float)
        t0, t1 = int(t[0]), int(t[-1]); n = (t1 - t0) // 60 + 1
        gt = t0 + np.arange(n, dtype=np.int64) * 60
        src = np.clip(np.searchsorted(t, gt, side="right") - 1, 0, None)
        has = t[src] == gt
        F = features(gt, o[src], h[src], l[src], cl[src], np.where(has, v[src], 0.0), has)
        for tk in ticks:
            i = (tk - t0) // 60
            if 120 <= i < n:
                tick_feat.setdefault(tk, {})[sym] = {f: float(F[f][i]) for f in feats if f in F}
    up.close()
    n_new = 0; now = datetime.now(KST).isoformat(timespec="seconds"); srcsha = sha_file(LEDGER)
    for c in todo:
        tk = int(c["signal_bar_epoch"]) // TICK * TICK
        fp = tick_feat.get(tk, {}).get(c["symbol"])
        if not fp:
            continue
        row = dict(fp)
        # 횡단면 백분위(그 틱의 302종목)
        peers = tick_feat.get(tk, {})
        for f, key in (("r15", "rs_pct15"), ("r30", "rs_pct30"), ("r60", "rs_pct60")):
            vals = np.array([p[f] for p in peers.values() if np.isfinite(p[f])], float)
            row[key] = float((vals < row[f]).mean()) if len(vals) >= 20 and np.isfinite(row[f]) else np.nan
        x = np.array([row.get(f, np.nan) for f in feats], float)
        z = np.nan_to_num(np.clip((x - mu) / sd, -8, 8), nan=0.0, posinf=8.0, neginf=-8.0)
        p = float(1 / (1 + np.exp(-np.clip(np.r_[1.0, z] @ w, -30, 30))))
        hour = datetime.fromtimestamp(int(c["signal_bar_epoch"]), KST).hour
        con.execute("insert or ignore into shadow_eval values (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (c["id"], "UPBIT_GEN3", c["symbol"], int(c["signal_bar_epoch"]), hour, p,
                     int(p >= PWATCH_THR), int(not (9 <= hour < 13)), c.get("pnl_pct"),
                     (c.get("pnl_pct") - (COST_FULL - COST_LIGHT)) if c.get("pnl_pct") is not None else None,
                     c.get("ledger_label"), now, srcsha))
        n_new += 1
    con.commit()
    return n_new


def stats(con, where="1=1"):
    rows = con.execute(f"select pnl, pnl_cons from shadow_eval where {where} and pnl is not null").fetchall()
    x = np.array([r[0] for r in rows], float)
    y = np.array([r[1] for r in rows], float)
    if len(x) == 0:
        return dict(n=0)
    rng = np.random.default_rng(7611)
    m = rng.choice(x, (2000, len(x))).mean(axis=1)
    eq = np.cumsum(x); peak = np.maximum.accumulate(eq)
    return dict(n=int(len(x)), mean=round(float(x.mean()), 4), median=round(float(np.median(x)), 4),
                sum=round(float(x.sum()), 3), win=round(float((x > 0).mean()), 4),
                ci95=[round(float(np.percentile(m, 2.5)), 4), round(float(np.percentile(m, 97.5)), 4)],
                mdd=round(float((eq - peak).min()), 3),
                cons_mean=round(float(y.mean()), 4), cons_sum=round(float(y.sum()), 3))


def report(con):
    arms = {"A_GEN3_baseline": stats(con),
            "B4_PWATCH50(p>=0.1022)": stats(con, "pass_pwatch=1"),
            "B3a_09-13시제외": stats(con, "pass_hour=1"),
            "B4_AND_B3a": stats(con, "pass_pwatch=1 and pass_hour=1")}
    return arms


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--report", action="store_true")
    a = ap.parse_args()
    con = sqlite3.connect(OUT_DB); ensure_db(con)
    n_new = 0 if a.report else collect_and_join(con)
    n_total = con.execute("select count(*) from shadow_eval").fetchone()[0]
    run_id = f"{VERSION}-{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}"
    if not a.report:
        con.execute("insert or replace into runs values (?,?,?,?,?,?,?)",
                    (run_id, datetime.now(KST).isoformat(timespec="seconds"), n_new, n_total, VERSION,
                     sha_file(__file__), "append-only; non-trading; read-only source"))
        con.commit()
    arms = report(con)
    out = dict(version=VERSION, at=datetime.now(KST).isoformat(timespec="seconds"), run_id=run_id,
               n_new=n_new, n_total=n_total, arms=arms,
               boundary=dict(trading=False, orders=False, writes=[OUT_DB, RUN_JSON],
                             sources_read_only=[UP_DB, LEDGER, FROZEN]),
               note="비거래 Shadow. A/B는 동일 체결·동일 비용이며 미래 데이터가 쌓일수록 갱신된다.")
    json.dump(out, open(RUN_JSON, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
