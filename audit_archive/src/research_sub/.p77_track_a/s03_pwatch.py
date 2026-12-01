#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P77 트랙A 3-C — p_watch 횡단면 특징 감사.

질문
  1) `p76_pwatch50_shadow.py` 의 peers 가 정말 '그 틱의 302종목 횡단면'인가?
  2) 결측률·peer_count·특징 목록·원래 동결 모델과의 점수 오차는 얼마인가?
  3) 잘못됐다면 실제 302종목 횡단면으로 27건 WATCH 평가를 다시 하면 결론이 바뀌는가?
  4) 청산 후 사후 점수 평가와 신호 시점 불변 미래 Shadow 를 분리한다.

경계: upbit_1m.db mode=ro + PRAGMA query_only=ON, 동결모델/패널 read-only,
      GEN3 원장 스냅샷(research/.p77_track_a/snapshots/)만 읽는다. 쓰기는 .p77_track_a/.
"""
import json, os, sqlite3, hashlib, time
from datetime import datetime, timezone, timedelta
import numpy as np
import polars as pl

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p77_track_a"
UP_DB = f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
FROZEN = f"{ROOT}/research/.p61_track_a/frozen_watch_p61.json"
PANEL_X = f"{ROOT}/research/.p60_track_b/X.npy"
PANEL_TICKS = f"{ROOT}/research/.p60_track_b/ticks.npy"
PANEL_VALID = f"{ROOT}/research/.p60_track_b/valid.npy"
PANEL_MKS = f"{ROOT}/research/.p60_track_b/mks.json"
WR = f"{ROOT}/research/.p60_track_b/watch_rows.npz"
WP = f"{ROOT}/research/.p60_track_b/watch_pred.npz"
P75_PARQ = f"{ROOT}/research/.p75_analysis/out/gen3_pwatch.parquet"
KST = timezone(timedelta(hours=9))
TICK = 300
THR = 0.1022
COST_LIGHT, COST_FULL = 0.2, 1.0
WATCH_FEATS = ["r5", "r15", "r30", "r60", "tvx", "ltv60", "fill60", "rs_pct15", "rs_pct30", "rs_pct60",
               "volx", "rng15", "rng30", "rng60", "comp", "hl15", "hl30", "disthi60", "disthi120",
               "ma_ratio", "ma20slope15", "brk30", "supdist30", "vol60"]
P59_FEATS = ["r5", "r15", "r30", "r60", "r120", "vol15", "vol60", "volx", "tv5", "tv30", "tv60", "tv120",
             "tvx", "ltv60", "rng15", "rng30", "rng60", "rng120", "comp", "disthi60", "disthi120", "hl15",
             "hl30", "supdist30", "ma_ratio", "ma20slope15", "brk30", "brk60", "fill60", "rs_pct15",
             "rs_pct30", "rs_pct60", "rs_pct120", "rs_med15", "rs_med60"]


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
    c.execute("PRAGMA query_only=ON")
    return c


def sha_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for ch in iter(lambda: f.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


# ══════════════════════════════════════ p59 패널 특징 정의 그대로
def to_grid(t, o, h, l, c, v):
    t0, t1 = int(t[0]), int(t[-1])
    n = (t1 - t0) // 60 + 1
    tt = t0 + np.arange(n, dtype=np.int64) * 60
    src = np.clip(np.searchsorted(t, tt, side="right") - 1, 0, None)
    has = t[src] == tt
    return {"t0": t0, "n": n, "o": o[src], "h": h[src], "l": l[src], "c": c[src],
            "v": np.where(has, v[src], 0.0), "has": has}


def _rsum(a, k):
    o = np.full(len(a), np.nan)
    if len(a) >= k:
        cs = np.concatenate([[0.0], np.cumsum(a)])
        o[k - 1:] = cs[k:] - cs[:-k]
    return o


def _rmean(a, k):
    return _rsum(a, k) / k


def _rstd(a, k):
    """pandas rolling(k).std() 와 동일(ddof=1)."""
    m = _rmean(a, k)
    ss = _rsum(a * a, k)
    var = (ss - k * m * m) / (k - 1)
    return np.sqrt(np.maximum(var, 0.0))


def _rmax(a, k):
    o = np.full(len(a), np.nan)
    if len(a) >= k:
        o[k - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    return o


def _rmin(a, k):
    o = np.full(len(a), np.nan)
    if len(a) >= k:
        o[k - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    return o


def grid_features(g):
    c, h, l, v = g["c"], g["h"], g["l"], g["v"]
    n = g["n"]
    eps = 1e-12

    def ret(k):
        a = np.full(n, np.nan)
        a[k:] = c[k:] / np.maximum(c[:-k], eps) - 1.0
        return a

    lr = np.zeros(n)
    lr[1:] = np.log(np.maximum(c[1:], eps) / np.maximum(c[:-1], eps))
    vol15, vol60 = _rstd(lr, 15), _rstd(lr, 60)
    tv = c * v
    tv5, tv30, tv60, tv120 = _rsum(tv, 5), _rsum(tv, 30), _rsum(tv, 60), _rsum(tv, 120)
    base5 = tv60 / 12.0
    tvx = np.where(base5 > 1e-6, tv5 / np.maximum(base5, 1e-9), np.nan)
    h15, h30, h60, h120 = _rmax(h, 15), _rmax(h, 30), _rmax(h, 60), _rmax(h, 120)
    l5, l10, l15, l30, l60, l120 = _rmin(l, 5), _rmin(l, 10), _rmin(l, 15), _rmin(l, 30), _rmin(l, 60), _rmin(l, 120)
    rng15 = (h15 - l15) / np.maximum(c, eps)
    rng30 = (h30 - l30) / np.maximum(c, eps)
    rng60 = (h60 - l60) / np.maximum(c, eps)
    rng120 = (h120 - l120) / np.maximum(c, eps)
    comp = np.where(rng120 > 1e-6, rng15 / np.maximum(rng120, 1e-9), np.nan)
    sh = lambda a, k: np.concatenate([np.full(k, np.nan), a[:-k]]) if k < n else np.full(n, np.nan)
    hl15 = np.where(np.arange(n) >= 9, (l5 > sh(l5, 5)).astype(float), np.nan)
    l10p1, l10p2 = sh(l10, 10), sh(l10, 20)
    hl30 = np.where(np.arange(n) >= 29, (l10 > l10p1).astype(float) + (l10p1 > l10p2).astype(float), np.nan)
    supdist30 = c / np.maximum(l30, eps) - 1.0
    ma5, ma20 = _rmean(c, 5), _rmean(c, 20)
    ma_ratio = ma5 / np.maximum(ma20, eps) - 1.0
    ma20slope15 = ma20 / np.maximum(sh(ma20, 15), eps) - 1.0
    brk30 = c / np.maximum(sh(h30, 1), eps) - 1.0
    brk60 = c / np.maximum(sh(h60, 1), eps) - 1.0
    fill60 = _rmean(g["has"].astype(float), 60)
    return {"r5": ret(5), "r15": ret(15), "r30": ret(30), "r60": ret(60), "r120": ret(120),
            "vol15": vol15, "vol60": vol60, "volx": np.where(vol60 > 1e-9, vol15 / np.maximum(vol60, 1e-12), np.nan),
            "tv5": tv5, "tv30": tv30, "tv60": tv60, "tv120": tv120, "tvx": tvx,
            "ltv60": np.log1p(np.maximum(tv60, 0)), "rng15": rng15, "rng30": rng30, "rng60": rng60,
            "rng120": rng120, "comp": comp, "disthi60": c / np.maximum(h60, eps) - 1.0,
            "disthi120": c / np.maximum(h120, eps) - 1.0, "hl15": hl15, "hl30": hl30, "supdist30": supdist30,
            "ma_ratio": ma_ratio, "ma20slope15": ma20slope15, "brk30": brk30, "brk60": brk60, "fill60": fill60}


def spearman(a, b):
    ra, rb = rank01(a), rank01(b)
    m = np.isfinite(ra) & np.isfinite(rb)
    ra, rb = ra[m], rb[m]
    if len(ra) < 3:
        return float("nan")
    return float(np.corrcoef(ra, rb)[0, 1])


def rank01(a):
    a = np.asarray(a, float)
    out = np.full(a.shape, np.nan)
    ok = np.isfinite(a); n = int(ok.sum())
    if n == 0:
        return out
    v = a[ok]; order = np.argsort(v, kind="mergesort"); sv = v[order]
    ranks = np.empty(n); i = 0
    while i < n:
        j = i
        while j + 1 < n and sv[j + 1] == sv[i]:
            j += 1
        ranks[i:j + 1] = (i + j) / 2.0
        i = j + 1
    r = np.empty(n); r[order] = ranks
    out[ok] = r / max(n - 1, 1)
    return out


def score(feats_rows, w, mu, sd):
    x = np.array([feats_rows.get(f, np.nan) for f in WATCH_FEATS], float)
    z = np.clip((x - mu) / sd, -8, 8)
    z = np.nan_to_num(z, nan=0.0, posinf=8.0, neginf=-8.0)
    return float(1 / (1 + np.exp(-np.clip(np.r_[1.0, z] @ w, -30, 30))))


def stats_from(pnls):
    x = np.array([p for p in pnls if p is not None], float)
    if len(x) == 0:
        return dict(n=0)
    rng = np.random.default_rng(7611)
    m = rng.choice(x, (4000, len(x))).mean(axis=1)
    eq = np.cumsum(x); peak = np.maximum.accumulate(eq)
    return dict(n=int(len(x)), mean=round(float(x.mean()), 4), median=round(float(np.median(x)), 4),
                sum=round(float(x.sum()), 3), win=round(float((x > 0).mean()), 4),
                ci95=[round(float(np.percentile(m, 2.5)), 4), round(float(np.percentile(m, 97.5)), 4)],
                mdd=round(float((eq - peak).min()), 3),
                mean_full=round(float(np.mean([p - (COST_FULL - COST_LIGHT) for p in x])), 4))


def main():
    t0 = time.time()
    res = {"generated_kst": datetime.now(KST).isoformat(timespec="seconds")}
    wm = json.load(open(FROZEN))
    fin = wm["models"]["FINAL"]; feats = wm["features"]
    assert feats == WATCH_FEATS, (feats, WATCH_FEATS)
    w = np.asarray(fin["w"], float); mu = np.asarray(fin["mu"], float); sd = np.asarray(fin["sd"], float)
    gate = wm["gate"]

    # ── 원장 스냅샷
    snaps = sorted(os.listdir(f"{OUT}/snapshots"))
    snap = f"{OUT}/snapshots/{snaps[-1]}"
    led = json.load(open(snap))
    trades = [c for c in led.get("closed", []) if c.get("signal_bar_epoch") and c.get("pnl_pct") is not None]
    res["ledger_snapshot"] = dict(file=snap, sha256=sha_file(snap), last_run_at=led.get("last_run_at"),
                                  n_closed=len(led.get("closed", [])), n_used=len(trades))
    res["inputs_sha256"] = dict(frozen=FROZEN and sha_file(FROZEN), p75_pwatch=P75_PARQ and sha_file(P75_PARQ),
                                up_db_stat=os.stat(UP_DB).st_mtime)

    # ── 1) 현재 구현(peers=GEN3 등장 종목) 재현: p75 산출물 사용
    cur = pl.read_parquet(P75_PARQ)
    res["p75_gen3_pwatch_rows"] = int(cur.height)
    res["p75_columns"] = list(cur.columns)

    # ── 2) 실제 302종목 횡단면 재계산
    need = {}
    need2 = set()          # (tick, offset) — off 0: p75/p76 정렬, off -1: 패널(마감봉) 정렬
    needs_meta = []
    for c in trades:
        sig = int(c["signal_bar_epoch"])
        tk_main = sig // TICK * TICK                       # p75/p76 가 쓴 틱
        tk_asof = -(-(sig + 60) // TICK) * TICK            # 신호봉 마감 후 첫 5분 틱 = 인과적으로 알 수 있는 시점
        need.setdefault(tk_main, set()).add(c["symbol"])
        need.setdefault(tk_asof, set()).add(c["symbol"])
        need2.add((tk_main, 0)); need2.add((tk_main, -1)); need2.add((tk_asof, -1))
        needs_meta.append((c, tk_main, tk_asof))
    con = ro(UP_DB)
    syms = [r[0] for r in con.execute("SELECT DISTINCT market FROM candles_1m ORDER BY market")]
    feat_at = {}    # tick -> {sym: {feat: v}}
    used_syms = 0
    for si, s in enumerate(syms):
        rr = con.execute("SELECT ts_utc,open,high,low,close,volume FROM candles_1m WHERE market=? ORDER BY ts_utc", (s,)).fetchall()
        if not rr:
            continue
        t = np.array([int(datetime.strptime(x[0][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()) for x in rr], np.int64)
        o = np.array([x[1] for x in rr], float); h = np.array([x[2] for x in rr], float)
        l = np.array([x[3] for x in rr], float); cl = np.array([x[4] for x in rr], float); v = np.array([x[5] for x in rr], float)
        g = to_grid(t, o, h, l, cl, v)
        F = grid_features(g)
        used_syms += 1
        for (tk, off) in need2:
            i = (tk - g["t0"]) // 60 + off
            if 120 <= i < g["n"]:
                feat_at.setdefault((tk, off), {})[s] = {f: float(F[f][i]) for f in P59_FEATS if f in F}
    con.close()
    # 횡단면 백분위(302종목, rank01, n>=5) — (tick, off) 별
    for tk, d in feat_at.items():
        for src, key in (("r15", "rs_pct15"), ("r30", "rs_pct30"), ("r60", "rs_pct60"), ("r120", "rs_pct120")):
            vals = np.array([x[src] for x in d.values()], float)
            pct = rank01(vals)
            for (sym, row), pv in zip(d.items(), pct):
                row[key] = float(pv)
        med15 = np.nanmedian([x["r15"] for x in d.values()]) if d else np.nan
        for row in d.values():
            row["rs_med15"] = float(row["r15"] - med15) if np.isfinite(row["r15"]) else np.nan
            row["rs_med60"] = np.nan
    # p_watch (302 횡단면)
    true_p, peer_counts, missing = {}, {}, {}
    for key, d in feat_at.items():
        n_fin = {f: int(sum(1 for x in d.values() if np.isfinite(x.get(f, np.nan)))) for f in WATCH_FEATS}
        peer_counts[key] = len(d)
        missing[key] = {f: round(1 - n_fin[f] / max(len(d), 1), 4) for f in WATCH_FEATS}
        for sym, row in d.items():
            true_p[(sym,) + key] = score(row, w, mu, sd)

    # ── 3) P60 동결 패널과 대조(재현 정확도 + 원 모델 점수 오차)
    X = np.load(PANEL_X, mmap_mode="r"); ticks = np.load(PANEL_TICKS)
    valid = np.load(PANEL_VALID, mmap_mode="r"); mks = json.load(open(PANEL_MKS))
    tidx = {int(t): i for i, t in enumerate(ticks)}
    sidx = {m: i for i, m in enumerate(mks)}
    fi = {f: i for i, f in enumerate(P59_FEATS)}
    feat_err = {f: [] for f in WATCH_FEATS}
    p_panel_vals, p_recomp_vals = [], []
    for (tk, off), d in feat_at.items():
        if off != -1:
            continue
        ti = tidx.get(tk)
        if ti is None:
            continue
        for sym, row in d.items():
            si_ = sidx.get(sym)
            if si_ is None:
                continue
            for f in WATCH_FEATS:
                a = row.get(f, np.nan); b = float(X[si_, ti, fi[f]])
                if np.isfinite(a) and np.isfinite(b):
                    feat_err[f].append(abs(a - b))
    feat_mae = {f: (round(float(np.mean(v)), 8) if v else None) for f, v in feat_err.items()}

    # 원 모델 점수 오차: watch_pred p_surge (게이트 통과 셀)
    wr = np.load(WR); wp = np.load(WP)
    row_map = {}
    for k in range(len(wr["rsi"])):
        row_map[(int(wr["rsi"][k]), int(wr["rti"][k]))] = k
    pairs = []
    for (tk, off), d in feat_at.items():
        if off != -1:
            continue
        ti = tidx.get(tk)
        if ti is None:
            continue
        for sym, row in d.items():
            si_ = sidx.get(sym)
            if si_ is None:
                continue
            k = row_map.get((si_, ti))
            if k is None:
                continue
            p_panel_vals.append(float(wp["p_surge"][k])); p_recomp_vals.append(score(row, w, mu, sd))
    if p_panel_vals:
        a = np.array(p_panel_vals, float); b = np.array(p_recomp_vals, float)
        ok = np.isfinite(a) & np.isfinite(b)
        d = np.abs(a[ok] - b[ok])
        res["model_score_validation"] = dict(
            n_pairs=int(ok.sum()), n_nonfinite=int((~ok).sum()),
            mae=round(float(d.mean()), 10), rmse=round(float(np.sqrt((d ** 2).mean())), 10),
            max_abs=round(float(d.max()), 10), spearman=round(spearman(a[ok], b[ok]), 8),
            note="동결 패널(watch_pred.p_surge)과 이 스크립트의 재계산 p_watch 비교(게이트 통과 셀)")
    res["feature_reproduction_mae_vs_panel"] = feat_mae

    # ── 3b) 모델 적용 코드 동일성(패널 특징 그대로 → 점수): 블록별 동결 모델 사용
    #      watch_pred.p_surge 는 walk-forward 블록별 예측(W1·W2·W3·FINAL for OOS)이다.
    blk = wp["block"]
    par = {}
    for name, bname in (("W1", "W1"), ("W2", "W2"), ("W3", "W3"), ("FINAL", "OOS")):
        mm = wm["models"][name]
        ww = np.asarray(mm["w"] if "w" in mm else mm["surge"]["w"], float)
        mmu = np.asarray(mm["mu"] if "mu" in mm else mm["surge"]["mu"], float)
        msd = np.asarray(mm["sd"] if "sd" in mm else mm["surge"]["sd"], float)
        rows = np.where(blk == bname)[0]
        if rows.size == 0:
            continue
        Xb = np.stack([np.asarray(X[int(wr["rsi"][r]), int(wr["rti"][r]), [fi[f] for f in WATCH_FEATS]], float) for r in rows], axis=0)
        Z = np.clip((Xb - mmu) / msd, -8, 8)
        Z = np.nan_to_num(Z, nan=0.0, posinf=8.0, neginf=-8.0)
        p = 1 / (1 + np.exp(-np.clip(np.column_stack([np.ones(rows.size), Z]) @ ww, -30, 30)))
        ref = np.asarray(wp["p_surge"][rows], float)
        ok = np.isfinite(ref)
        par[bname] = dict(n=int(ok.sum()), mae=float(np.mean(np.abs(p[ok] - ref[ok]))),
                          max_abs=float(np.max(np.abs(p[ok] - ref[ok]))))
    res["model_code_parity_on_panel_features"] = dict(
        per_block=par,
        note=("패널 특징 24개를 그대로 넣고 블록별 동결 모델로 계산한 값 vs watch_pred.p_surge. "
              "동일 코드 경로면 1e-8 수준이어야 한다."))

    # ── 3c) GEN3 신호(전부 OOS 구간)에 대해 동결 FINAL 모델 재현 오차
    finw = wm["models"]["FINAL"]
    wf = np.asarray(finw["w"] if "w" in finw else finw["surge"]["w"], float)
    muf = np.asarray(finw["mu"] if "mu" in finw else finw["surge"]["mu"], float)
    sdf = np.asarray(finw["sd"] if "sd" in finw else finw["surge"]["sd"], float)

    # ── 4) 현재 구현 vs 302 횡단면    # ── 4) 현재 구현 vs 302 횡단면: 같은 거래에서의 점수 오차
    # p75 parquet 은 symbol 컬럼이 'market' 명
    symcol = "market" if "market" in cur.columns else "symbol"
    cur_map = {}
    for r in cur.to_dicts():
        cur_map[(r[symcol], int(r["tick"]))] = float(r["p_watch"])
    # 현재 구현의 peers = 그 틱에 '평가 대상으로 등장한 GEN3 종목' 집합(need) 이다.
    ticks_main = sorted({tm for _, tm, _ in needs_meta})
    peer_cnt_cur, miss_cur = {}, {}
    for tk in ticks_main:
        peer_cnt_cur[tk] = len(need.get(tk, ()))
        miss_cur[tk] = round(1 - len(need.get(tk, ())) / max(len(feat_at.get((tk, 0), {})), 1), 4)
    diffs, curs, trues, ranks = [], [], [], []
    for c in trades:
        tk = int(c["signal_bar_epoch"]) // TICK * TICK
        key = (c["symbol"], tk)
        if key in cur_map and (c["symbol"], tk, 0) in true_p:
            curs.append(cur_map[key]); trues.append(true_p[(c["symbol"], tk, 0)])
    if curs:
        a = np.array(curs); b = np.array(trues)
        res["peers_vs_true_cross_section"] = dict(
            n=len(a), mae=round(float(np.mean(np.abs(a - b))), 6),
            rmse=round(float(np.sqrt(np.mean((a - b) ** 2))), 6), max_abs=round(float(np.max(np.abs(a - b))), 6),
            corr_pearson=round(float(np.corrcoef(a, b)[0, 1]), 6),
            spearman=round(spearman(a, b), 6),
            n_pass_current=int((a >= THR).sum()), n_pass_true=int((b >= THR).sum()),
            n_same_pass=int(((a >= THR) == (b >= THR)).sum()))
    res["peer_count"] = dict(
        current_peers=dict(min=int(min(peer_cnt_cur.values())), median=float(np.median(list(peer_cnt_cur.values()))),
                           max=int(max(peer_cnt_cur.values())),
                           total_symbols_mean=round(float(np.mean(list(peer_cnt_cur.values()))), 2)),
        true_cross_section=dict(min=int(min(v for k, v in peer_counts.items() if k[1] == 0)),
                                median=float(np.median([v for k, v in peer_counts.items() if k[1] == 0])),
                                max=int(max(v for k, v in peer_counts.items() if k[1] == 0)),
                                total_symbols_mean=round(float(np.mean([v for k, v in peer_counts.items() if k[1] == 0])), 2)),
        n_ticks=len(peer_counts),
        n_ticks_main=len(ticks_main), n_ticks_all=len(peer_counts),
        missing_rate_true={f: round(float(np.mean([missing[(tk, 0)][f] for tk in ticks_main if (tk, 0) in missing])), 4) for f in WATCH_FEATS},
        features_24=WATCH_FEATS,
        per_tick=[dict(tick_utc=t, tick_kst=datetime.fromtimestamp(t, KST).strftime("%Y-%m-%d %H:%M"),
                       n_eval_symbols=len(need.get(t, ())), peer_count_current=peer_cnt_cur[t],
                       peer_count_302=peer_counts.get((t, 0)),
                       missing_rate_max=round(max(missing[(t, 0)].values()), 4) if (t, 0) in missing else None)
                  for t in ticks_main],
        implementation_bug=("p76_pwatch50_shadow.py 는 peers = 해당 틱에 등장한 GEN3 평가대상 종목만 사용. "
                            "302종목 횡단면이 아니며, peer_count 가 1~수 개로 붕괴해 rs_pct15/30/60 이 "
                            "사실상 '거래들 사이의 순위'가 된다."))

    # ── 4b) 동결 WATCH 게이트 통과율(모델이 실제로 쓰이던 모집단인지)
    def gate_pass(row):
        try:
            r5max = row.get("r5", np.nan)
            return bool(np.isfinite(row.get("tv60", np.nan)) and row["tv60"] >= gate["liq_min_krw"]
                        and np.isfinite(row.get("fill60", np.nan)) and row["fill60"] >= gate["fill60_min"]
                        and np.isfinite(row.get("tvx", np.nan)) and row["tvx"] >= gate["tvx_min"]
                        and np.isfinite(r5max) and r5max < gate["r5_max_30m"])
        except Exception:
            return False
    gate_rows = []
    for c in trades:
        tk = int(c["signal_bar_epoch"]) // TICK * TICK
        d = feat_at.get((tk, 0), {}).get(c["symbol"])
        gate_rows.append(bool(d and gate_pass(d)))
    res["frozen_gate_audit"] = dict(
        gate=gate, n=len(gate_rows), n_pass=int(sum(gate_rows)), pass_rate=round(float(np.mean(gate_rows)), 4),
        note="동결 WATCH 모델은 이 게이트를 통과한 셀에서만 정의된다. GEN3 신호를 게이트 밖에서 채점하면 모델 사용 조건 위반.")

    # ── 5) 27건 WATCH 평가 재실시 (실제 302 횡단면 p_watch)
    rows = []
    for c in trades:
        sig = int(c["signal_bar_epoch"])
        tk = sig // TICK * TICK
        tk_asof = -(-(sig + 60) // TICK) * TICK
        pj = true_p.get((c["symbol"], tk, 0))
        pj2 = true_p.get((c["symbol"], tk, -1))
        pa = true_p.get((c["symbol"], tk_asof, -1))
        pc = cur_map.get((c["symbol"], tk))
        rows.append(dict(symbol=c["symbol"], tick=tk, tick_asof=tk_asof, pnl=c["pnl_pct"], p_true=pj,
                         p_true_panelalign=pj2, p_asof=pa, p_current=pc,
                         signal_kst=datetime.fromtimestamp(int(c["signal_bar_epoch"]), KST).strftime("%Y-%m-%d %H:%M:%S"),
                         entry_kst=c.get("entry_ts"), exit_kst=c.get("exit_ts"),
                         first_received_kst=c.get("first_received_at"), decision_kst=c.get("decision_at")))
    truev = np.array([r["p_true"] for r in rows if r["p_true"] is not None])
    curarm = [r for r in rows if r["p_current"] is not None and r["p_current"] >= THR]
    truearm = [r for r in rows if r["p_true"] is not None and r["p_true"] >= THR]
    asofarm = [r for r in rows if r["p_asof"] is not None and r["p_asof"] >= THR]
    panelarm = [r for r in rows if r["p_true_panelalign"] is not None and r["p_true_panelalign"] >= THR]
    res["watch_eval"] = dict(
        n_trades=len(rows), n_scored_true=int(len(truev)),
        n_missing_current=int(sum(1 for r in rows if r["p_current"] is None)),
        n_missing_true=int(sum(1 for r in rows if r["p_true"] is None)),
        original=dict(arm="p_current>=0.1022 (기존 구현 27건)", stats=stats_from([r["pnl"] for r in curarm]),
                      symbols=sorted({r["symbol"] for r in curarm})),
        corrected=dict(arm="p_true(302종목 횡단면, 같은 틱)>=0.1022", stats=stats_from([r["pnl"] for r in truearm]),
                       symbols=sorted({r["symbol"] for r in truearm}), n_agree_with_original=len({(r["symbol"], r["tick"]) for r in truearm} & {(r["symbol"], r["tick"]) for r in curarm})),
        corrected_asof=dict(arm="p_asof(신호봉 마감 후 첫 틱, 인과)>=0.1022", stats=stats_from([r["pnl"] for r in asofarm]),
                            symbols=sorted({r["symbol"] for r in asofarm})),
        corrected_panel_align=dict(arm="p_true(302 횡단면, 패널 정렬 i-1, 같은 틱)>=0.1022",
                                   stats=stats_from([r["pnl"] for r in panelarm]),
                                   symbols=sorted({r["symbol"] for r in panelarm})),
        baseline_all=stats_from([r["pnl"] for r in rows]),
        verdict=None)

    # ── 6) 신호 시점 불변 Shadow vs 사후 평가 분리
    shadow = []
    for r in rows:
        shadow.append(dict(signal_time=r["signal_kst"], symbol=r["symbol"], p_watch_signal_time=r["p_asof"],
                           pass_watch=int(r["p_asof"] >= THR) if r["p_asof"] is not None else None,
                           entry_time=r["entry_kst"], exit_time=r["exit_kst"],
                           realized_pnl_pct=r["pnl"],
                           note="p_watch는 신호봉까지의 데이터만 사용(불변). pnl은 청산 후 확정값(사후)."))
    res["immutable_shadow"] = dict(
        definition="신호 시점에 계산 가능한 p_watch(과거 데이터만) — 이후 데이터가 바뀌어도 값이 변하지 않음",
        n=len(shadow), items=shadow[:60],
        ex_post_note=("기존 27건 WATCH 평가는 이미 청산된 거래의 실현 pnl 로 평균을 낸 '사후 재채점'이다. "
                      "미래 Shadow 는 신호 시점 점수와 그 이후 실현을 분리 기록해야 한다."))

    json.dump(res, open(f"{OUT}/s03_pwatch.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: res[k] for k in ("ledger_snapshot", "peer_count", "peers_vs_true_cross_section",
                                          "model_score_validation")}, ensure_ascii=False, indent=1)[:4000])
    print("watch_eval", json.dumps({k: (v if k not in ("original", "corrected", "corrected_asof") else {kk: vv for kk, vv in v.items() if kk != "symbols"})
                                    for k, v in res["watch_eval"].items()}, ensure_ascii=False, indent=1))
    print("elapsed", round(time.time() - t0, 1))


if __name__ == "__main__":
    main()
