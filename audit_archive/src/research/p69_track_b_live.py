#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_b_live.py — 제69차 트랙B: LIVE_PROSPECTIVE_SHADOW 최초 독립 미래 예측.

원칙
  · 운영 예약 등록 없이 **현재 시점**의 최신 완결 5분봉만 사용.
  · 판단봉은 (봉 시작 + 5분 + 시장 지연) ≤ 현재시각 일 때만 사용.
  · 5분봉 완결은 마지막 1분봉(bar_ts+240) 영수증이 결정시각 이전에 도착한 경우만 인정.
    영수증이 없거나 늦은 봉은 예측하지 않고 `n_blocked_receipt` 로 센다(수신시각 임의 생성 금지).
  · 봉이 현재와 1시간 이상 떨어져 있으면(장 마감·수집 정지) 예측하지 않고 사유를 남긴다.
  · 생성시각(actual_created_utc) > 판단봉 시작, < 2h 창 종료, 모델 학습시각 ≤ 생성시각을 실측 기록.
"""
from __future__ import annotations

import argparse
import pickle
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p69_track_b_common as C   # noqa: E402
import p69_track_b_build as B    # noqa: E402
import p68_track_b_multimarket as M68   # noqa: E402

MM = C.MM69
TICK = C.TICK


def ds(mk):
    z = dict(np.load(MM / f"{mk}_dataset.npz", allow_pickle=False))
    z["nxt"] = np.load(MM / f"{mk}_nxt.npy")
    z["entry_ok"] = np.load(MM / f"{mk}_entry_ok.npy")
    return z


def load_model(mk, variant="purged"):
    with open(MM / f"models_{variant}" / f"{mk}.pkl", "rb") as f:
        return pickle.load(f)


def latest_rows(mk, z, now, max_age_s=3600):
    """종목별 최신 '완결+지연경과' 5분봉 행 → [(row, bin, bar_ts, decision_ts)]."""
    b0 = int(z["b0"]); lag = C.MARKETS[mk]["lag_s"]
    syms = z["sym"]; bins = z["bin"]
    uni, st = np.unique(syms, return_index=True)
    en = np.append(st[1:], len(syms))
    out = []
    stale = 0
    for u, a, b in zip(uni, st, en):
        arr = bins[a:b]
        bar_close = (arr.astype(np.int64) + b0 + 1) * TICK
        dec = bar_close + lag
        elig = (dec <= now) & (bar_close <= now - lag)
        if not elig.any():
            continue
        j = int(np.where(elig)[0].max())
        if not C.in_session(mk, int(bar_close[j]) - 1):
            continue
        if now - int(bar_close[j]) > max_age_s:
            stale += 1
            continue
        out.append((a + j, int(arr[j]), int(arr[j] + b0) * TICK, int(dec[j])))
    return out, stale


def tick(verbose=True):
    t0 = time.time()
    metas = {mk: B.build_market(mk, verbose=False) for mk in C.MARKETS}
    if verbose:
        print(f"datasets rebuilt {round(time.time()-t0,1)}s", flush=True)
    con = C.db_open(C.LEDGER69, fresh=False)
    con.execute("PRAGMA journal_mode=WAL")
    now = C.utcnow()
    tick_id = f"live-{now}"
    total = 0
    per = {}
    for mk in C.MARKETS:
        z = ds(mk)
        X = z["X"]; syms = z["sym"]
        mod = load_model(mk, "purged")
        mmeta = C.jload(MM / "models_purged" / f"{mk}_meta.json") or {}
        rows, stale = latest_rows(mk, z, now)
        if not rows:
            per[mk] = {"rows": 0, "blocked_receipt": 0, "stale": stale,
                       "note": "장 마감·수집 정지(1시간 내 완결봉 없음)"}
            con.execute("INSERT OR REPLACE INTO ticks VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (f"{tick_id}-{mk}", mk, None, None, 0, 0, 0, 0,
                         round((time.time() - t0) * 1000, 1), None, "stale", "no_fresh_bar", now))
            con.commit()
            if verbose:
                print(f"[{mk}] live rows=0 (stale_symbols={stale})", flush=True)
            continue
        pairs = [(str(syms[r]), bt) for r, _b, bt, _d in rows]
        last1m, minutes = C.receipt_map(mk, pairs)
        keep = []
        blocked = 0
        late = 0
        for r, bnum, bar_ts, dec in rows:
            ra = last1m.get((str(syms[r]), bar_ts))
            if ra is None:
                blocked += 1
                continue
            dec2 = max(int(dec), int(ra))          # 수신정렬: 영수증 도착 이후로 결정시각 확정
            if dec2 > now:
                late += 1
                continue
            keep.append((r, bnum, bar_ts, dec2, int(ra)))
            if int(ra) > int(dec):
                late += 1
        if late:
            print(f"[{mk}] receive-aligned decisions={late}", flush=True)
        if not keep:
            per[mk] = {"rows": 0, "blocked_receipt": blocked, "stale": stale}
            con.execute("INSERT OR REPLACE INTO ticks VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (f"{tick_id}-{mk}", mk, None, None, len(rows), 0, blocked, 0,
                         round((time.time() - t0) * 1000, 1), None, "blocked",
                         "receipt_missing_or_late", now))
            con.commit()
            if verbose:
                print(f"[{mk}] live rows=0 blocked_receipt={blocked}", flush=True)
            continue
        ridx = np.array([k[0] for k in keep], np.int64)
        M = X[ridx]
        pr = M68._predict_rows(M, mod, mk)
        p24 = pr.get("p5_24h", np.full(len(keep), np.nan))
        order = np.argsort(-np.nan_to_num(p24, nan=-1))
        rank = np.empty(len(keep), np.int32); rank[order] = np.arange(1, len(keep) + 1)
        created = C.utcnow()
        flt = lambda x: float(x) if np.isfinite(x) else None       # noqa: E731
        pay = []
        for j, (r, bnum, bar_ts, dec, ra) in enumerate(keep):
            sym = str(syms[r])
            pid = "live-" + C.sha_obj([mk, sym, dec, created])[:24]
            per_h = []
            for hz in ("2h", "6h", "24h", "72h"):
                per_h += [flt(pr[f"p5_{hz}"][j]), flt(pr[f"p10_{hz}"][j]), flt(pr[f"p20_{hz}"][j]),
                          flt(pr[f"mfe_{hz}"][j]), flt(pr[f"mae_{hz}"][j]), flt(pr[f"t5_{hz}"][j]),
                          flt(pr[f"ptp_{hz}"][j]), flt(pr[f"psl_{hz}"][j]), flt(pr[f"pne_{hz}"][j]),
                          flt(pr[f"expnet_{hz}"][j])]
            tail = [1 if np.isfinite(pr["mfe_24h"][j]) else 0, int(rank[j]), None, None, None, None,
                    flt(M[j, C.FEATS.index("logprice")]), "p69_live_prospective_shadow", "live_tick"]
            pay.append((pid, "LIVE_PROSPECTIVE_SHADOW", mk, sym, int(dec), int(bar_ts + TICK),
                        int(bar_ts), int(ra), "BAR_RECEIPT_LAST1M", 1,
                        round(int(dec) - int(ra), 3), int(created), None,
                        mmeta.get("model_version"), mmeta.get("model_sha256"),
                        mmeta.get("feature_sha256"), mmeta.get("trained_at_ts"),
                        mmeta.get("label_cutoff_ts"), C.MARKETS[mk]["tz_note"])
                       + tuple(per_h) + tuple(tail))
        con.executemany(f"INSERT OR IGNORE INTO predictions VALUES ({','.join(['?']*len(pay[0]))})", pay)
        stat = []
        for p in pay:
            for hz in C.HB:
                stat.append((p[0], hz, mk, int(p[4]), int(p[4]) + C.HORIZ[hz], None,
                             "NOT_MATURED", "LIVE_WINDOW_OPEN", created))
        con.executemany("INSERT OR IGNORE INTO prediction_status VALUES (?,?,?,?,?,?,?,?,?)", stat)
        latest_bar = max(k[2] for k in keep)
        window_end = max(int(k[3]) for k in keep) + C.HORIZ["2h"]
        con.execute("INSERT OR REPLACE INTO ticks VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (f"{tick_id}-{mk}", mk, int(max(k[2] for k in keep)), int(max(k[3] for k in keep)),
                     len(rows), len(pay), blocked, 0, round((time.time() - t0) * 1000, 1),
                     None, "ok", f"stale_symbols={stale} align=RECEIVE_ALIGNED", created))
        con.execute("INSERT OR REPLACE INTO live_proof VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (f"{tick_id}-{mk}", mk, tick_id, len(pay), int(created), int(latest_bar), int(max(k[3] for k in keep)),
                     int(window_end), int(created > latest_bar), int(created < window_end),
                     mmeta.get("trained_at_ts"), mmeta.get("label_cutoff_ts"),
                     "created>latest_bar & created<window_end & receipt_proven", created))
        con.commit()
        total += len(pay)
        per[mk] = {"rows": len(pay), "blocked_receipt": blocked, "stale": stale,
                   "latest_bar": C.kst(latest_bar), "created": C.kst(created),
                   "decision": C.kst(int(max(k[3] for k in keep)))}
        if verbose:
            print(f"[{mk}] live rows={len(pay)} blocked_receipt={blocked} stale={stale} "
                  f"latest_bar={C.kst(latest_bar)}", flush=True)
    con.close()
    out = {"tick_id": tick_id, "at": C.now_kst(), "created_utc": now, "total": total, "by_market": per,
           "elapsed_s": round(time.time() - t0, 1), "datasets": metas}
    C.jsave(C.OUT69 / f"live_tick_{now}.json", out)
    C.jsave(C.OUT69 / "live_last.json", out)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ticks", type=int, default=1)
    ap.add_argument("--gap", type=float, default=0.0)
    a = ap.parse_args()
    for i in range(a.ticks):
        if i and a.gap:
            time.sleep(a.gap)
        tick()


if __name__ == "__main__":
    main()
