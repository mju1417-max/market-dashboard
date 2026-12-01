#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_b_build.py — 제69차 트랙B: 3시장 5분 특징·라벨 재구축(교정판).

p68 build 대비 교정(감사 근거)
  B1) 라벨 가용성 `d_end_bin` 을 **전 종목 1패스 후 확정** — p68은 종목 루프 중에 갱신해
      알파벳 앞 종목의 라벨이 bin 0에서 잘렸다(종목 순서 의존).
  B2) 행 유효조건에서 `entry`(다음 봉 시가) 요구를 제거 — 마지막 완결봉도 특징 행으로 남겨
      LIVE 예측이 가능하게 하고, 라벨은 entry 있을 때만 계산(없으면 NaN = 미성숙).
  B3) `nxt_bin`(다음 가용 봉)·`entry_ok`·`entry` 를 저장 — 라벨 종료(label_end)와 성숙 판정을
      원장에서 정확히 재계산하기 위해.
그 외 특징·라벨 정의는 p68과 동일(비교 가능성 유지). 기존 p68 코드는 임포트만 한다.
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p69_track_b_common as C   # noqa: E402
import p68_track_b_multimarket as M68   # noqa: E402  (순수 함수 재사용)

TICK = C.TICK
HB = C.HB
FEATS = C.FEATS
LKEYS = C.LKEYS
MM = C.MM69


def build_market(mk: str, verbose=True):
    cfg = C.MARKETS[mk]
    W = C.WINDOWS[mk]
    t_from = C.ts_iso(W["build_from"])
    t_to = max(C.data_end(mk), int(time.time())) + 600
    syms = M68.market_universe(mk)
    t0 = time.monotonic()
    if verbose:
        print(f"[{mk}] bars load {len(syms)} symbols {C.kst(t_from)}~{C.kst(t_to)}", flush=True)
    bars = C.C68.bars_from_db(cfg["db"], cfg["key"], syms, t_from, t_to)
    b0 = t_from // TICK
    b1 = (t_to // TICK) + 1
    B = b1 - b0
    S = len(bars)
    store = {}
    mkt_r60 = np.zeros(B); mkt_r1440 = np.zeros(B)
    cnt60 = np.zeros(B); cnt1440 = np.zeros(B)
    breadth_pos = np.zeros(B); breadth_n = np.zeros(B)
    last_bar_bin = np.zeros(B, bool)
    for s, (sym, b) in enumerate(bars.items()):
        g = M68._agg5(b)
        i0 = (g["bin"] // TICK - b0).astype(np.int64)
        ok = (i0 >= 0) & (i0 < B)
        if not ok.any():
            continue
        c = np.full(B, np.nan); tv = np.zeros(B); n = np.zeros(B)
        h = np.full(B, np.nan); l = np.full(B, np.nan); o = np.full(B, np.nan)
        c[i0[ok]] = g["c"][ok]; o[i0[ok]] = g["o"][ok]
        h[i0[ok]] = g["h"][ok]; l[i0[ok]] = g["l"][ok]
        tv[i0[ok]] = g["tv"][ok]; n[i0[ok]] = g["n"][ok]
        cff = M68._ff(c)
        r5 = np.full(B, np.nan)
        r5[1:] = np.log(np.maximum(cff[1:], 1e-12) / np.maximum(cff[:-1], 1e-12))
        r60 = cff / M68._shift(cff, 12) - 1.0
        r1440 = cff / M68._shift(cff, 288) - 1.0
        store[sym] = {"c": c, "o": o, "h": h, "l": l, "tv": tv, "n": n}
        for arr, acc, cnt in ((r60, mkt_r60, cnt60), (r1440, mkt_r1440, cnt1440)):
            good = np.isfinite(arr)
            acc[good] += arr[good]; cnt[good] += 1
        good = np.isfinite(r5)
        breadth_n[good] += 1
        breadth_pos[good] += (r5[good] > 0)
        has_b = np.isfinite(c)
        last_bar_bin |= has_b
    mkt60 = np.where(cnt60 >= max(3, S * 0.05), mkt_r60 / np.maximum(cnt60, 1), np.nan)
    mkt1440 = np.where(cnt1440 >= max(3, S * 0.05), mkt_r1440 / np.maximum(cnt1440, 1), np.nan)
    breadth = np.where(breadth_n > 0, breadth_pos / np.maximum(breadth_n, 1), np.nan)
    mvol = M68._trailing_std(np.nan_to_num(mkt60, nan=0.0), 288)
    rz = np.full(B, np.nan)
    vals = np.where(np.isfinite(mkt1440), mkt1440, np.nan)
    for i in range(B):
        lo = max(0, i - 8640 + 1)
        seg = vals[lo:i + 1]
        seg = seg[np.isfinite(seg)]
        if seg.size >= 288 and seg.std() > 1e-9:
            rz[i] = (vals[i] - seg.mean()) / seg.std()
    # ── B1: 라벨 가용 끝빈을 전 종목 기준으로 먼저 확정(p68의 순서 의존 제거)
    d_end_bin = int(np.where(last_bar_bin)[0].max()) if last_bar_bin.any() else 0

    rows = {k: [] for k in ("sym", "bin", "feats", "lab", "nxt", "entry", "entry_ok")}
    sess_all = np.array([C.in_session(mk, int(t)) for t in (np.arange(B) + b0) * TICK + TICK], bool)
    for sym, d in store.items():
        c, o, h, l, tv, n = d["c"], d["o"], d["h"], d["l"], d["tv"], d["n"]
        has = np.isfinite(c)
        has_s = has & sess_all
        cff = M68._ff(c)
        F = {}
        r = lambda k: (cff / M68._shift(cff, k) - 1.0)      # noqa: E731
        F["ret5"], F["ret15"], F["ret30"], F["ret60"] = r(1), r(3), r(6), r(12)
        F["ret120"], F["ret1440"] = r(24), r(288)
        hf = np.where(has_s, h, -np.inf); lf = np.where(has_s, l, np.inf)
        cff_s = M68._ff(np.where(has_s, c, np.nan))
        for w, nm in ((3, "rng15"), (6, "rng30"), (12, "rng60"), (288, "rng1440")):
            F[nm] = (M68._roll_max(hf, w) - M68._roll_min(lf, w)) / cff
        tv3, tv12, tv288 = M68._roll_sum(tv, 3), M68._roll_sum(tv, 12), M68._roll_sum(tv, 288)
        F["ltv60"] = np.log10(1 + np.maximum(tv12, 1))
        F["ltv1440"] = np.log10(1 + np.maximum(tv288, 1))
        F["tvz24"] = F["ltv60"] - np.log10(1 + tv288 / 24.0)
        F["accel"] = tv3 / np.maximum(tv12 / 4.0, 1e-9)
        F["fill60"] = M68._roll_sum(n, 12) / 60.0
        F["fill1440"] = M68._roll_sum(n, 288) / 288.0
        m288 = M68._roll_max(hf, 288); n288 = M68._roll_min(lf, 288)
        F["disthi1440"] = cff / m288 - 1.0
        F["boxpos1440"] = (cff - n288) / np.maximum(m288 - n288, 1e-12)
        mae_c = M68._roll_sum(np.where(has, c, 0.0), 3) / np.maximum(M68._roll_sum(has.astype(float), 3), 1)
        F["ma15"] = cff / np.maximum(mae_c, 1e-12) - 1.0
        mae_c288 = M68._roll_sum(np.where(has, c, 0.0), 288) / np.maximum(M68._roll_sum(has.astype(float), 288), 1)
        F["ma1440"] = cff / np.maximum(mae_c288, 1e-12) - 1.0
        r5s = np.full(B, np.nan)
        r5s[1:] = np.log(np.maximum(cff[1:], 1e-12) / np.maximum(cff[:-1], 1e-12))
        F["vol1440"] = M68._trailing_std(np.nan_to_num(r5s, nan=0.0), 288)
        F["mkt_ret60"] = mkt60
        F["mkt_ret1440"] = mkt1440
        F["mkt_vol1440"] = mvol
        F["breadth5"] = breadth
        F["regime_z"] = rz
        F["excess60"] = F["ret60"] - mkt60
        F["logprice"] = np.log10(np.maximum(cff, 1e-9))
        hod = ((np.arange(B) + b0) * TICK + TICK + 9 * 3600) % 86400 / 86400.0
        F["hour_sin"] = np.sin(2 * np.pi * hod)
        F["hour_cos"] = np.cos(2 * np.pi * hod)
        # 다음 체결 가능 봉(≤60분) 시가 — 세션 내 봉만
        nxt = np.full(B, -1, dtype=np.int64)
        idx_has = np.where(has_s)[0]
        if idx_has.size:
            pos = 0
            for i in range(B):
                while pos < idx_has.size and idx_has[pos] <= i:
                    pos += 1
                if pos < idx_has.size and idx_has[pos] - i <= 12:
                    nxt[i] = idx_has[pos]
        entry = np.where(nxt >= 0, o[np.maximum(nxt, 0)], np.nan)
        entry_ok = np.isfinite(entry)
        lab = {}
        hmax72 = M68._fwd_max(hf, 864, None)
        lmin72 = M68._fwd_min(lf, 864)
        _ = (hmax72, lmin72)
        for hz, w in HB.items():
            lab[f"mfe_{hz}"] = M68._fwd_max(hf, w, None) / entry - 1.0
            lab[f"mae_{hz}"] = M68._fwd_min(lf, w) / entry - 1.0
            endc = np.full(B, np.nan)
            j = np.where(nxt >= 0, nxt + w - 1, -1)
            okj = (j >= 0) & (j < B) & (j <= d_end_bin)
            endc[okj] = cff_s[j[okj]]
            lab[f"r_{hz}"] = endc / entry - 1.0
            lab[f"pend_{hz}"] = np.where(nxt >= 0, (nxt + w - 1 > d_end_bin), True).astype(np.int8)
        thr5 = entry * 1.05; thr10 = entry * 1.10; thr20 = entry * 1.20; thrsl = entry * 0.95
        t5 = M68._first_hit(hf, lf, thr5, 864, True)
        t10 = M68._first_hit(hf, lf, thr10, 864, True)
        t20 = M68._first_hit(hf, lf, thr20, 864, True)
        tsl = M68._first_hit(hf, lf, thrsl, 864, False)
        lab["t5"], lab["t10"], lab["t20"], lab["t_sl5"] = t5, t10, t20, tsl
        for hz, w in HB.items():
            lab[f"hit5_{hz}"] = (t5 >= 0) & (t5 <= w)
            lab[f"hit10_{hz}"] = (t10 >= 0) & (t10 <= w)
            lab[f"hit20_{hz}"] = (t20 >= 0) & (t20 <= w)
            tp = (t5 >= 0) & (t5 <= w) & ((tsl < 0) | (t5 < tsl))
            sl = (tsl >= 0) & (tsl <= w) & ((t5 < 0) | (tsl <= t5))
            lab[f"tp_{hz}"] = tp.astype(np.int8)
            lab[f"sl_{hz}"] = sl.astype(np.int8)
            lab[f"ne_{hz}"] = (~tp & ~sl).astype(np.int8)
        # B2: entry 없어도(마지막 봉) 행 유지
        valid = has_s & (cff >= cfg["price_floor"]) & np.isfinite(F["ret60"])
        ii = np.where(valid)[0]
        if ii.size == 0:
            continue
        M = np.vstack([F[f][ii] for f in FEATS if f != "rs_pct60"]).T.astype(np.float32)
        Lc = np.vstack([lab[k][ii] for k in LKEYS]).T.astype(np.float32)
        rows["sym"].append(np.full(ii.size, sym, dtype=object))
        rows["bin"].append(ii.astype(np.int32))
        rows["feats"].append(M)
        rows["lab"].append(Lc)
        rows["nxt"].append(nxt[ii].astype(np.int32))
        rows["entry"].append(entry[ii].astype(np.float64))
        rows["entry_ok"].append(entry_ok[ii].astype(np.int8))
    sym_all = np.concatenate(rows["sym"]) if rows["sym"] else np.array([], dtype=object)
    bin_all = np.concatenate(rows["bin"]) if rows["bin"] else np.array([], dtype=np.int32)
    Xb = np.vstack(rows["feats"]) if rows["feats"] else np.zeros((0, C.NF - 1), np.float32)
    L = np.vstack(rows["lab"]) if rows["lab"] else np.zeros((0, len(LKEYS)), np.float32)
    nxt_all = np.concatenate(rows["nxt"]) if rows["nxt"] else np.array([], np.int32)
    entry_all = np.concatenate(rows["entry"]) if rows["entry"] else np.array([], np.float64)
    entry_ok_all = np.concatenate(rows["entry_ok"]) if rows["entry_ok"] else np.array([], np.int8)
    names = [f for f in FEATS if f != "rs_pct60"]
    rs = np.full(Xb.shape[0], np.nan, dtype=np.float32)
    if Xb.shape[0]:
        r60 = Xb[:, names.index("ret60")]
        order = np.lexsort((r60, bin_all))
        b_sorted = bin_all[order]
        rs_sorted = np.empty(order.size, dtype=np.float32)
        start = 0
        while start < order.size:
            end = start + 1
            while end < order.size and b_sorted[end] == b_sorted[start]:
                end += 1
            n_g = end - start
            rs_sorted[start:end] = (np.arange(1, n_g + 1) / n_g).astype(np.float32)
            start = end
        rs[order] = rs_sorted
    X = np.zeros((Xb.shape[0], C.NF), np.float32)
    for j, f in enumerate(FEATS):
        X[:, j] = rs if f == "rs_pct60" else Xb[:, names.index(f)]
    del Xb
    MM.mkdir(parents=True, exist_ok=True)
    np.save(MM / f"{mk}_L.npy", L)
    for _hz in HB:
        cols_h = [f"mfe_{_hz}", f"mae_{_hz}", f"r_{_hz}", f"hit5_{_hz}", f"hit10_{_hz}",
                  f"hit20_{_hz}", "t5", f"tp_{_hz}", f"sl_{_hz}"]
        np.save(MM / f"{mk}_lab_{_hz}.npy", L[:, [C.LI[c] for c in cols_h]])
    np.save(MM / f"{mk}_bin.npy", bin_all)
    np.save(MM / f"{mk}_sym.npy", sym_all.astype(str))
    np.save(MM / f"{mk}_nxt.npy", nxt_all)
    np.save(MM / f"{mk}_entry.npy", entry_all)
    np.save(MM / f"{mk}_entry_ok.npy", entry_ok_all)
    np.savez_compressed(MM / f"{mk}_dataset.npz", X=X, L=L, sym=sym_all.astype(str),
                        bin=bin_all, b0=np.int64(b0), B=np.int64(B),
                        feats=np.array(FEATS), labkeys=np.array(LKEYS), d_end=np.int64(d_end_bin))
    meta = {"market": mk, "n_symbols": len(store), "n_rows": int(X.shape[0]),
            "n_entry_ok": int(entry_ok_all.sum()), "b0": int(b0), "B": int(B),
            "grid_start": C.kst(int(b0) * TICK), "grid_end": C.kst(int(b1) * TICK),
            "d_end_bin": int(d_end_bin), "d_end_ts": C.kst((int(d_end_bin) + int(b0)) * TICK + TICK),
            "data_end": C.kst(C.data_end(mk)), "feats": FEATS, "labkeys": LKEYS,
            "cost_bps": cfg["cost_bps"], "lag_s": cfg["lag_s"], "lag_source": cfg["lag_src"],
            "gate": {"price_floor": cfg["price_floor"], "entry_required_for_row": False,
                     "label_needs_entry": True, "d_end_bin_fixed_by_first_pass": True},
            "built_at": C.now_kst(), "elapsed_s": round(time.monotonic() - t0, 1)}
    C.jsave(MM / f"{mk}_meta.json", meta)
    if verbose:
        print(f"[{mk}] built rows={X.shape[0]} entry_ok={int(entry_ok_all.sum())} "
              f"symbols={len(store)} d_end={C.kst((int(d_end_bin)+int(b0))*TICK+TICK)} "
              f"{meta['elapsed_s']}s", flush=True)
    return meta


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", default=None)
    a = ap.parse_args()
    out = {}
    for mk in ([a.market] if a.market else list(C.MARKETS)):
        out[mk] = build_market(mk)
    C.jsave(C.OUT69 / "build_summary.json", out)


if __name__ == "__main__":
    main()
