#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P78 6항 — UP 90일 아카이브 워크포워드(학습→검증→봉인 OOS) + KR/US 시간순 검증.

  · UP: `research/.p64_long_data/bars` (2026-08-24~11-21, 300마켓 1분봉) 전수 재스캔.
        확장창(expanding) 4폴드. 임계값은 검증구간에서 1회 선택, 봉인 OOS는 마지막에 1회만 평가.
  · KR/US: 확보 기간(각 ~10일) 내 2폴드 시간순 검증 + 표본 부족 명시.
산출: out/walkforward_UP90.json, out/walkforward_KRUS.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys
import time

import numpy as np
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p78_common as C
from p78_strategy import portfolio

OUT = "<WORKSPACE>/research/.p78_work/out"
ARCH = "<WORKSPACE>/research/.p64_long_data/bars"
USE = ["P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL"]
BASE = ["B_GEN3"]
RULES = ["FIX60", "FIX120", C.PRIMARY_RULE]
COOLDOWN = 1800
DAY = 86400


def d2ts(s):
    return int(datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())


def build_market_index():
    """아카이브 전체 as-of 시장 중앙값. 분 단위 격자 행렬(1.6MB/일)로 메모리를 억제한다.

    격자 셀 = 그 분 봉 종가의 as-of 30/60분 수익률(%, 5분 이상 결측이면 NaN).
    셀 값은 모두 그 분 봉(가용시각 = 분+60초)까지의 정보만 쓴다 → 미래정보 0.
    """
    import polars as pl
    fs = sorted(glob.glob(f"{ARCH}/*.parquet"))
    tmin, tmax = None, None
    for f in fs:
        d = pl.read_parquet(f, columns=["ts"])
        lo = int(d["ts"].min()); hi = int(d["ts"].max())
        tmin = lo if tmin is None else min(tmin, lo)
        tmax = hi if tmax is None else max(tmax, hi)
    n_min = (tmax - tmin) // 60 + 2
    colmap, mats = {}, {"30": None, "60": None}
    t0 = time.time()
    for fn, store in C.iter_archive_batches():
        for s, d in store.items():
            if s not in colmap:
                colmap[s] = len(colmap)
                for k in mats:
                    if mats[k] is None or mats[k].shape[1] < len(colmap):
                        newm = np.full((n_min, len(colmap) + 250), np.nan, dtype=np.float32)
                        if mats[k] is not None:
                            newm[:, :mats[k].shape[1]] = mats[k]
                        mats[k] = newm
            col = colmap[s]
            ts, c = d["ts"], d["c"]
            gi = np.clip((ts - tmin) // 60, 0, n_min - 1)
            for span, key in ((1800, "30"), (3600, "60")):
                j = np.searchsorted(ts, ts - span, side="right") - 1
                ok = j >= 0
                jj = np.where(ok, j, 0)
                stale = np.where(ok, ts - ts[jj], 10 ** 9) > span + 300
                good = ok & (~stale)
                r = np.full(ts.size, np.nan, dtype=np.float32)
                r[good] = ((c[good] / c[jj[good]] - 1.0) * 100.0).astype(np.float32)
                mats[key][gi[good], col] = r[good]
        print(f"  index {fn} syms={len(colmap)} {time.time()-t0:.0f}s", flush=True)
    out = {}
    for key in mats:
        M = mats[key][:, :len(colmap)]
        S = np.sort(M, axis=1)                       # NaN은 뒤로
        cnt = np.isfinite(M).sum(axis=1)
        med = np.full(S.shape[0], np.nan, dtype=np.float32)
        ok = cnt >= 20
        mid = cnt[ok] // 2
        med[ok] = S[ok, mid]
        out[key] = (med, cnt)
        del S, M
    out["tmin"] = tmin
    out["n_min"] = n_min
    out["nsym"] = len(colmap)
    return out


def scan_archive(mi):
    rows = []
    t0 = time.time()
    mkt30, mkt60, tmin = mi["30"][0], mi["60"][0], mi["tmin"]
    for fn, store in C.iter_archive_batches():
        for s, d in store.items():
            ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
            m = c.size
            f = C.features(d)
            gi = np.clip((ts - tmin) // 60, 0, len(mkt30) - 1)
            aligned = ((ts - tmin) % 60) == 0
            m30 = np.where(aligned, mkt30[gi], np.nan).astype(np.float32)
            m60 = np.where(aligned, mkt60[gi], np.nan).astype(np.float32)
            f["mkt_med30"] = m30; f["mkt_med60"] = m60
            f["rel30"] = f["ret_30"] - m30
            tv = c * v
            ar = np.arange(m)
            recency = np.zeros(m, bool); recency[1:] = (np.diff(ts) <= 300)
            span_ok = np.ones(m, bool)
            ii = ar[C.MIN_HIST:]
            span_ok[ii] = (ts[ii] - ts[ii - C.MIN_HIST]) <= 3 * DAY
            elig = ((ar >= C.MIN_HIST) & recency & span_ok & np.isfinite(f["turnover_60"])
                    & (f["turnover_60"] >= 1.0e8) & (c >= 10.0) & (ar + 1 < m))
            if not elig.any():
                continue
            masks = C.pattern_masks(f, c, 1.0e8, None)
            masks["B_GEN3"] = (np.isfinite(f["ipos"]) & (f["ipos"] <= 0.15) & (f["ret_60"] <= -1.5)
                               & (f["turnover_60"] >= 1e7) & (c >= 10.0))
            data_end = int(ts[-1] + 60)
            for pname, mask in masks.items():
                idxs = np.flatnonzero(mask & elig)
                lastp = -10 ** 18
                for i in idxs:
                    t = int(ts[i])
                    if t - lastp < COOLDOWN:
                        continue
                    lastp = t
                    ets = int(ts[i + 1]); epx = float(o[i + 1])
                    if not (np.isfinite(epx) and epx > 0):
                        continue
                    lab = C.labels(ts, h, l, c, i, ets, epx, None, data_end)
                    ex = C.exits(ts, h, l, c, i, ets, epx, None, data_end, float(f["atr_pct_60"][i]))
                    r = dict(symbol=s, ts=t, entry_ts=ets, entry_px=epx, pattern=pname,
                             h60=lab[60]["fmax"], h60s=lab[60]["status"],
                             h120=lab[120]["fmax"], h120s=lab[120]["status"],
                             race=lab["first_touch"]["race"],
                             t2=lab["first_touch"].get("t2", np.nan), data_end=data_end)
                    for rr in RULES:
                        r[rr] = ex[rr]["net"]; r[rr + "_exit"] = ex[rr]["exit_ts"]
                        r[rr + "_reason"] = ex[rr]["reason"]
                        r[rr + "_hold"] = ex[rr]["hold_min"]
                        r[rr + "_net_alt"] = ex[rr].get("net_alt", np.nan)
                    r[C.PRIMARY_RULE + "_ambig"] = int(bool(ex[C.PRIMARY_RULE].get("ambiguous")))
                    for k in C.FEATURE_COLS:
                        r[k] = float(f[k][i]) if np.isfinite(f[k][i]) else None
                    rows.append(r)
        print(f"  archive {fn} rows={len(rows)} {time.time()-t0:.0f}s", flush=True)
    return rows


def fold_defs():
    return [
        dict(name="F1", train=("2026-08-24", "2026-09-19"), val=("2026-09-20", "2026-10-04"),
             oos=("2026-10-05", "2026-10-14")),
        dict(name="F2", train=("2026-08-24", "2026-10-04"), val=("2026-10-05", "2026-10-19"),
             oos=("2026-10-20", "2026-10-29")),
        dict(name="F3", train=("2026-08-24", "2026-10-19"), val=("2026-10-20", "2026-11-03"),
             oos=("2026-11-04", "2026-11-13")),
        dict(name="F4", train=("2026-08-24", "2026-11-03"), val=("2026-11-04", "2026-11-13"),
             oos=("2026-11-14", "2026-11-21")),
    ]


def day_of(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%d")


def run_up():
    t0 = time.time()
    print("[wf] pass1 market index", flush=True)
    mi = build_market_index()
    print(f"[wf] index done {time.time()-t0:.0f}s grids={len(mi['30'][0])} syms={mi['nsym']}", flush=True)
    rows = scan_archive(mi)
    print(f"[wf] scan done rows={len(rows)} {time.time()-t0:.0f}s", flush=True)
    del mi
    for r in rows:
        r["day"] = day_of(r["ts"])
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    from sklearn.metrics import roc_auc_score
    out = dict(market="UP", source="research/.p64_long_data/bars (300마켓, 2026-08-24~11-21)",
               cost_pct=0.20, slots=3, rule=C.PRIMARY_RULE, folds=[], n_rows=len(rows))
    for fd in fold_defs():
        tr = [r for r in rows if fd["train"][0] <= r["day"] <= fd["train"][1]]
        va = [r for r in rows if fd["val"][0] <= r["day"] <= fd["val"][1]]
        oo = [r for r in rows if fd["oos"][0] <= r["day"] <= fd["oos"][1]]
        rec = dict(name=fd["name"], windows=fd, n_train=len(tr), n_val=len(va), n_oos=len(oo))
        if len(tr) < 200 or len(oo) < 50:
            rec["note"] = "표본 부족"
            out["folds"].append(rec)
            continue
        Xtr = np.column_stack([np.array([np.nan if r.get(c) is None else r[c] for r in tr], float)
                               for c in C.FEATURE_COLS])
        ytr = np.array([1 if (r["h60"] is not None and r["h60"] >= 2.0) else 0 for r in tr])
        med = np.nanmedian(Xtr, axis=0); med = np.where(np.isfinite(med), med, 0.0)
        sc = StandardScaler().fit(np.where(np.isfinite(Xtr), Xtr, med))
        m = LogisticRegression(max_iter=3000, C=0.5).fit(sc.transform(np.where(np.isfinite(Xtr), Xtr, med)), ytr)

        def score(sub):
            X = np.column_stack([np.array([np.nan if r.get(c) is None else r[c] for r in sub], float)
                                 for c in C.FEATURE_COLS])
            return m.predict_proba(sc.transform(np.where(np.isfinite(X), X, med)))[:, 1]
        pv = score(va); po = score(oo); ptr = score(tr)
        thr_hi = float(np.quantile(pv, 0.90))     # 검증구간에서 1회 선택(상위 10%)
        thr_md = float(np.quantile(pv, 0.75))

        def mk(sub, p, base_cost=0.20):
            t = []
            for r, pv_ in zip(sub, p):
                v = r.get(C.PRIMARY_RULE)
                reason = r.get(C.PRIMARY_RULE + "_reason")
                t.append(dict(symbol=r["symbol"], entry_ts=r["entry_ts"],
                              exit_ts=r.get(C.PRIMARY_RULE + "_exit"),
                              entry_px=r.get("entry_px"),
                              hold=r.get(C.PRIMARY_RULE + "_hold"), score=float(pv_),
                              is_train=False, pattern=r["pattern"],
                              _ambig=bool(r.get(C.PRIMARY_RULE + "_ambig")),
                              _net_alt=(None if r.get(C.PRIMARY_RULE + "_net_alt") is None
                                        or not np.isfinite(r.get(C.PRIMARY_RULE + "_net_alt"))
                                        else float(r[C.PRIMARY_RULE + "_net_alt"]) - base_cost),
                              _unresolved=(reason == "NOT_MATURED"),
                              _early_forced=(reason == "SESSION_END"),
                              **{C.PRIMARY_RULE: (None if v is None else v - base_cost)}))
                t[-1]["_mtm_net"] = t[-1][C.PRIMARY_RULE]
            return t
        def stats(sub, p, label, base_cost=0.20):
            t = mk(sub, p, base_cost)
            pf = portfolio(t, C.PRIMARY_RULE, off=9 * 3600)
            h60 = [r["h60"] for r in sub if r["h60"] is not None]
            h120 = [r["h120"] for r in sub if r["h120"] is not None]
            t2 = [dict(x, **{C.PRIMARY_RULE: (None if x[C.PRIMARY_RULE] is None
                                             else x[C.PRIMARY_RULE] + base_cost - 1.0)}) for x in t]
            return dict(label=label, n=len(sub),
                        p_hit2_60=round(float(np.mean([x >= 2 for x in h60])), 4) if h60 else None,
                        p_hit5_120=round(float(np.mean([x >= 5 for x in h120])), 4) if h120 else None,
                        portfolio=pf,
                        cost1p0=portfolio(t2, C.PRIMARY_RULE, off=9 * 3600) if t2 else None)
        rec["validation"] = dict(n=len(va), thr_q90=round(thr_hi, 5), thr_q75=round(thr_md, 5),
                                 auc_tr=round(float(roc_auc_score(ytr, ptr)), 4) if len(set(ytr)) > 1 else None,
                                 p_hit2_60=round(float(np.mean([1 if (r["h60"] or 0) >= 2 else 0 for r in va])), 4))
        rec["oos"] = {
            "all_patterns": stats(oo, po, "sealed OOS · 패턴 전체(필터 없음)"),
            "lr_top10": stats([r for r, p_ in zip(oo, po) if p_ >= thr_hi],
                              [p_ for p_ in po if p_ >= thr_hi], "sealed OOS · 검증구간 q90 고정 임계값"),
            "lr_top25": stats([r for r, p_ in zip(oo, po) if p_ >= thr_md],
                              [p_ for p_ in po if p_ >= thr_md], "sealed OOS · 검증구간 q75 고정 임계값"),
        }
        for pat in USE + BASE:
            sub = [r for r in oo if r["pattern"] == pat]
            if sub:
                rec["oos"][f"pattern_{pat}"] = stats(sub, [0.5] * len(sub), f"sealed OOS · {pat} 단독")
        out["folds"].append(rec)
        a = rec["oos"]["all_patterns"]["portfolio"]
        print(f"  {fd['name']} tr={len(tr)} val={len(va)} oos={len(oo)} thr={thr_hi:.4f} "
              f"oos_all n={a.get('n_filled')} settled={a.get('n_settled')} "
              f"open={a.get('n_open_unresolved')} net={a.get('mean_net')} "
              f"ret={a.get('portfolio_return_pct')} rMDD={a.get('realized_mdd_pct')} "
              f"mMDD={a.get('mtm_mdd_pct')} p2_60={rec['oos']['all_patterns']['p_hit2_60']}", flush=True)
    out["elapsed_sec"] = round(time.time() - t0)
    json.dump(out, open(f"{OUT}/walkforward_UP90.json", "w"), ensure_ascii=False, indent=1)
    print(f"[wf] written rows={len(rows)} {time.time()-t0:.0f}s")


def run_krus():
    """KR/US: 확보 기간 내 2폴드 시간순(전반 학습 → 후반 검증, 누적 학습)."""
    out = dict(note="KR/US 1분봉 확보 기간이 각 ~10일이라 3폴드 불가 → 시간순 2폴드 + 표본부족 명시",
               markets={})
    for tag, days in (("KR_full", None), ("US_regular", None)):
        df = C.read_signals(tag, OUT)
        want = (["symbol", "entry_ts", "is_train", "pattern", "h60_fmax", "h60_status",
                 f"{C.PRIMARY_RULE}_net", f"{C.PRIMARY_RULE}_exit_ts", f"{C.PRIMARY_RULE}_ambig"])
        d = df.select([c for c in want if c in df.columns]).to_dicts()
        days_sorted = sorted({day_of(r["entry_ts"]) for r in d})
        folds = []
        if len(days_sorted) >= 6:
            cut1 = len(days_sorted) // 3
            cut2 = 2 * len(days_sorted) // 3
            windows = [(days_sorted[0], days_sorted[cut1 - 1], days_sorted[cut1], days_sorted[cut2 - 1]),
                       (days_sorted[0], days_sorted[cut2 - 1], days_sorted[cut2], days_sorted[-1])]
        else:
            windows = []
        for k, (t0d, t1d, o0d, o1d) in enumerate(windows):
            tr = [r for r in d if t0d <= day_of(r["entry_ts"]) <= t1d]
            oo = [r for r in d if o0d <= day_of(r["entry_ts"]) <= o1d]
            if len(oo) < 30:
                folds.append(dict(name=f"K{k+1}", train=f"{t0d}~{t1d}", oos=f"{o0d}~{o1d}",
                                  note="표본 부족", n_oos=len(oo)))
                continue
            t = [dict(symbol=r["symbol"], entry_ts=r["entry_ts"],
                      exit_ts=r.get(f"{C.PRIMARY_RULE}_exit_ts"), hold=None, score=0.5, is_train=False,
                      pattern=r["pattern"], _ambig=bool(r.get(f"{C.PRIMARY_RULE}_ambig")), _net_alt=None,
                      **{C.PRIMARY_RULE: (None if r.get(f"{C.PRIMARY_RULE}_net") is None
                                          else r[f"{C.PRIMARY_RULE}_net"] - (0.41 if "KR" in tag else 0.20))})
                 for r in oo]
            pf = portfolio(t, C.PRIMARY_RULE, off=9 * 3600 if "KR" in tag else -5 * 3600)
            h60 = [r["h60_fmax"] for r in oo if r["h60_fmax"] is not None]
            folds.append(dict(name=f"K{k+1}", train=f"{t0d}~{t1d}", oos=f"{o0d}~{o1d}",
                              n_train=len(tr), n_oos=len(oo),
                              p_hit2_60=round(float(np.mean([x >= 2 for x in h60])), 4) if h60 else None,
                              portfolio=pf))
        out["markets"][tag] = dict(days=days_sorted, n_signals=len(d), folds=folds)
        print(f"  {tag} days={len(days_sorted)} folds={len(folds)}", flush=True)
    json.dump(out, open(f"{OUT}/walkforward_KRUS.json", "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["up", "krus"])
    a = ap.parse_args()
    if a.what == "up":
        run_up()
    else:
        run_krus()
