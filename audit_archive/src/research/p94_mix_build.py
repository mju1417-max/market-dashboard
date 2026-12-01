#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""92차 DDEV-20261127-03 1단계 — 기존 후보 + 관찰목록 '혼합 팔' 표본 구성 (읽기 전용).

무엇을 만드나  research/.p94_mix/mix_pool.pkl
  두 풀의 후보를 **5분 회차 단위**로 정렬해 같은 표에 놓는다.
    pool='A'  기존 EARLY_CAPTURE_R1 후보(timely, research/.p93_watch/a_alerts.pkl) — 정보 도착 t_known 을 회차로 올림
    pool='B'  관찰목록 재평가 트리거(TTL 480분, watch_alerts.pkl tone=ttl480) — round_ep 그대로
  각 행: 회차(R), 판단봉, 그 시점 특징(값), 세 가지 점수(R1·GAP_RS용 성분·LGBM 확률),
         회차 진입(첫 봉 시가)·120분 청산·왕복 0.1999% 차감 손익.

규칙은 결과를 보기 전에 고정한 `research/.p94_mix/spec.json` 을 그대로 읽어 쓴다.
  · 회차 진입 = R 이후 첫 봉 시가(15분 안), 청산 = 진입+120분 이하 마지막 봉 종가.
  · z 점수는 DEV 3일 두 풀 전체에서 계산한 평균·표준편차를 **파일에 저장**해 TEST·전진에 그대로 쓴다.

읽기 전용: upbit_1m.db(mode=ro) · a_alerts.pkl · watch_alerts.pkl · fold_models.pkl. 쓰기: research/.p94_mix/ 만.
사용: python3 research/p94_mix_build.py [--tag diag] [--window 2026-11-21 2026-11-27]
"""
from __future__ import annotations

import argparse
import json
import os
import pickle
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
R = os.path.join(WS, "research")
OUT = os.path.join(R, ".p94_mix")
P93 = os.path.join(R, ".p93_watch")
P92 = os.path.join(R, ".p92_rank")
FROZEN = os.path.join(R, ".p45_shadow", "fold_models.pkl")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
FEE, SLIP = 0.0005, 0.0005
HOLD_MIN = 120
PAD = 4 * 3600

sys.path.insert(0, R)
sys.path.insert(0, os.path.join(P92, "lgbpkg"))


def log(*a):
    print(*a, flush=True)


def r(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if (np.isnan(v) or np.isinf(v)) else round(v, k)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="diag")
    ap.add_argument("--window", nargs=2, default=None)
    a = ap.parse_args(argv)
    os.makedirs(OUT, exist_ok=True)
    spec = json.load(open(os.path.join(OUT, "spec.json"), encoding="utf-8"))
    W0, W1 = a.window or spec["data"]["window_kst"]
    DEV = spec["data"]["dev_days"]
    G0 = int(datetime.fromisoformat(W0 + "T00:00:00").replace(tzinfo=KST).timestamp())
    G1 = int(datetime.fromisoformat(W1 + "T00:00:00").replace(tzinfo=KST).timestamp())
    LO, HI = G0 - PAD, G1 + PAD
    GRID = np.arange(LO, HI, 60, dtype="int64")
    NF = len(GRID)
    idx_of = {int(t): i for i, t in enumerate(GRID)}

    # ── 1) 두 풀
    # diag 는 p93 산출물(11-21~26), 그 밖의 tag(전진)는 p94_mix_forward 가 만든 같은 이름 표본을 쓴다.
    if a.tag == "diag":
        A = pd.read_pickle(os.path.join(P93, "a_alerts.pkl"))
        B = pd.read_pickle(os.path.join(P93, "watch_alerts.pkl"))
        B = B[B.tone == "ttl480"].copy()
    else:
        A = pd.read_pickle(os.path.join(OUT, "a_alerts_%s.pkl" % a.tag))
        B = pd.read_pickle(os.path.join(OUT, "b_alerts_%s.pkl" % a.tag))
        if "tone" in B.columns:
            B = B[B.tone == "ttl480"].copy()
    A = A[(A.day >= W0) & (A.day < W1)].copy()
    B = B[(B.day >= W0) & (B.day < W1)].copy()
    log("pool rows A", len(A), "B", len(B))

    rows = []
    for x in A.itertuples(index=False):
        # 알림 시점 종가(ref_close)는 a_alerts 에 직접 없어 진입갭에서 역산한다(진입갭 정의 p93 그대로).
        try:
            refc = (float(x.entry_px) / (1.0 + float(x.entry_gap_pct) / 100.0)
                    if (x.entry_px is not None and x.entry_gap_pct is not None
                        and not (isinstance(x.entry_gap_pct, float) and np.isnan(x.entry_gap_pct))) else np.nan)
        except Exception:
            refc = np.nan
        rows.append(dict(pool="A", symbol=x.symbol, day=x.day,
                         t_info=float(x.t_known), round_ep=int(np.ceil(float(x.t_known) / 300.0) * 300),
                         decision_ep=int(x.ep), ref_close=refc,
                         ret5=float(x.ret5), ret15=float(x.ret15), ret60=float(x.ret60),
                         rs15=float(x.rs15), rs60=float(x.rs60), pos=float(x.pos),
                         score_ret15=float(x.ret15)))
    for x in B.itertuples(index=False):
        rows.append(dict(pool="B", symbol=x.symbol, day=x.day,
                         t_info=float(x.first_receipt_ep) if x.first_receipt_ep else float(x.t_last),
                         round_ep=int(x.round_ep), decision_ep=int(x.t_last) if x.t_last else None,
                         ref_close=float(x.px), ret5=float(x.ret5_pct), ret15=float(x.ret15_pct),
                         ret60=float(x.ret60_pct) if x.ret60_pct is not None else np.nan,
                         rs15=np.nan, rs60=np.nan, pos=np.nan,
                         score_ret15=(float(x.ret15_pct) if x.ret15_pct is not None else np.nan)))
    P = pd.DataFrame(rows)

    # ── 2) 봉 배열
    markets = sorted(set(P.symbol))
    lo_s = datetime.fromtimestamp(LO, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_s = datetime.fromtimestamp(HI, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    import sqlite3
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=180)
    con.execute("pragma busy_timeout=180000")
    bars = pd.read_sql_query(
        "select market, ts_utc, open, high, low, close, volume from candles_1m "
        "where ts_utc>=? and ts_utc<?", con, params=[lo_s, hi_s])
    con.close()
    bars["ep"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None)
                  .astype("datetime64[s]").astype("int64"))
    for c in ("open", "high", "low", "close", "volume"):
        bars[c] = bars[c].astype("float64")
    bars = bars[bars.market.isin(markets)].sort_values(["market", "ep"]).drop_duplicates(["market", "ep"])
    log("bars", len(bars), "markets", bars.market.nunique())

    # 17특징 행렬을 시장별로 한 번 만들고(시장 중앙값 ret60 은 전 종목 중앙값), 후보 시점만 뽑는다.
    close_m, high_m, low_m, vol_m = [], [], [], []
    syms = sorted(bars.market.unique())
    sidx = {s: i for i, s in enumerate(syms)}
    C = np.full((len(syms), NF), np.nan, dtype="float32")
    H = np.full((len(syms), NF), np.nan, dtype="float32")
    L = np.full((len(syms), NF), np.nan, dtype="float32")
    V = np.full((len(syms), NF), np.nan, dtype="float32")
    for s, g in bars.groupby("market", sort=False):
        i = sidx[s]
        j = ((g["ep"].to_numpy() - LO) // 60).astype("int64")
        ok = (j >= 0) & (j < NF)
        jj = j[ok]
        C[i, jj] = g["close"].to_numpy()[ok]
        H[i, jj] = g["high"].to_numpy()[ok]
        L[i, jj] = g["low"].to_numpy()[ok]
        V[i, jj] = g["volume"].to_numpy()[ok]
    # 결측 봉은 가격 ffill(거래 없음), 거래량 0 (p92_rank_eval 과 같은 처리)
    Cd = pd.DataFrame(C).ffill(axis=1).to_numpy(dtype="float32")
    Od = pd.DataFrame(np.where(np.isfinite(C), C, np.nan)).ffill(axis=1).to_numpy(dtype="float32")

    with np.errstate(invalid="ignore", divide="ignore"):
        r15 = np.full_like(Cd, np.nan)
        r15[:, 15:] = Cd[:, 15:] / np.where(Cd[:, :-15] > 0, Cd[:, :-15], np.nan) - 1.0
        r60 = np.full_like(Cd, np.nan)
        r60[:, 60:] = Cd[:, 60:] / np.where(Cd[:, :-60] > 0, Cd[:, :-60], np.nan) - 1.0
    mkt15 = np.nanmedian(r15, axis=0)
    mkt60 = np.nanmedian(r60, axis=0)
    del r15, r60
    log("market medians ready")

    # 60분 레인지 위치(0~1) — p92_rank_eval 과 같은 rolling 정의(axis 인자 없이 numpy)
    from p92_rank_eval import roll_max, roll_min
    cs_hi = roll_max(H.astype(np.float32), 60)
    cs_lo = roll_min(L.astype(np.float32), 60)
    pos_m = np.where(cs_hi > cs_lo, (Cd - cs_lo) / np.where(cs_hi > cs_lo, cs_hi - cs_lo, np.nan), np.nan)
    del cs_hi, cs_lo

    # ── 3) B 행: 판단봉 시점 특징 계산
    need_b = P[P.pool == "B"]
    for i, x in need_b.iterrows():
        s = x.symbol
        if s not in sidx or x.decision_ep is None:
            continue
        j = idx_of.get(int(x.decision_ep))
        if j is None or j < 60:
            continue
        row = sidx[s]
        P.at[i, "rs15"] = (P.at[i, "ret15"] - mkt15[j] * 100.0) if np.isfinite(mkt15[j]) else np.nan
        P.at[i, "rs60"] = (P.at[i, "ret60"] - mkt60[j] * 100.0) if np.isfinite(mkt60[j]) else np.nan
        P.at[i, "pos"] = float(pos_m[row, j]) if np.isfinite(pos_m[row, j]) else np.nan

    # ── 4) LGBM 점수(동결 fold3) — 두 풀 모두 같은 함수로 계산
    lgb_info = {"ok": False}
    P["lgbm_p"] = np.nan
    try:
        import lightgbm  # noqa: F401
        from p92_rank_eval import build_features, FEATURES
        with open(FROZEN, "rb") as f:
            fm = pickle.load(f)
        model = fm[3]
        med = np.asarray(model["med"], dtype="float64")
        mkt_med60_row = np.where(np.isfinite(mkt60), mkt60, 0.0).astype("float32")
        for s, g in P.groupby("symbol", sort=False):
            if s not in sidx:
                continue
            row = sidx[s]
            F = build_features(Cd[row:row + 1], H[row:row + 1], L[row:row + 1],
                               np.nan_to_num(V[row:row + 1], nan=0.0), GRID, mkt_med60_row=mkt_med60_row)
            X = np.empty((len(g), len(FEATURES)), dtype="float64")
            tcols = np.array([idx_of.get(int(t), -1) if pd.notna(t) else -1
                              for t in g.decision_ep], dtype="int64")
            for k, f_ in enumerate(FEATURES):
                colv = F[f_][0]
                X[:, k] = np.where(tcols >= 0, colv[np.maximum(tcols, 0)], np.nan)
            good = np.isfinite(X[:, FEATURES.index("f_ret_5m")]) & np.isfinite(X[:, FEATURES.index("f_ret_60m")])
            M = np.where(np.isfinite(X), X, med[None, :])
            p = model["gb"].predict_proba(M)[:, 1]
            p = np.where(good, p, np.nan)
            P.loc[g.index, "lgbm_p"] = p
        lgb_info = dict(ok=True, fold=3, model="LGBMClassifier(fold3, frozen 2026-11-21)",
                        scored=int(P.lgbm_p.notna().sum()), scored_pct=r(100.0 * P.lgbm_p.notna().mean(), 1))
    except Exception as exc:
        lgb_info = dict(ok=False, reason="%s: %s" % (type(exc).__name__, str(exc)[:200]))
    log("lgbm", lgb_info)

    # ── 5) 점수 — z 는 DEV(두 풀) 고정
    dev = P[P.day.isin(DEV)]
    zc = {}
    for col in ("ret60", "rs15"):
        v = dev[col].astype("float64")
        m, s = float(np.nanmean(v)), float(np.nanstd(v))
        zc[col] = dict(mean=m, std=(s if s and np.isfinite(s) and s > 0 else 1.0), n=int(v.notna().sum()))
    for col, z in zc.items():
        P["z_" + col] = (P[col].astype("float64") - z["mean"]) / z["std"]
    P["score_GAP_RS"] = -(P["z_ret60"].fillna(0.0) + P["z_rs15"].fillna(0.0))
    P["score_R1"] = (-(P.rs15 + P.rs60) * 0.5 + (P.pos - 0.15) * 4)
    P["score_LGBM"] = P["lgbm_p"]

    # ── 6) 회차 진입·청결·손익 (회차 기준으로 통일)
    has = np.isfinite(C)
    entry_ep = np.full(len(P), -1, dtype="int64")
    entry_px = np.full(len(P), np.nan)
    exit_ep = np.full(len(P), -1, dtype="int64")
    exit_px = np.full(len(P), np.nan)
    for i, x in enumerate(P.itertuples(index=False)):
        s = x.symbol
        if s not in sidx:
            continue
        row = sidx[s]
        j = int(np.searchsorted(GRID, int(x.round_ep), side="left"))
        while j < NF and not has[row, j]:
            j += 1
        if j >= NF or GRID[j] - int(x.round_ep) > 900:
            continue
        entry_ep[i], entry_px[i] = int(GRID[j]), float(Od[row, j])
        xt = entry_ep[i] + HOLD_MIN * 60
        jx = int(np.searchsorted(GRID, xt, side="right")) - 1
        while jx > j and not has[row, jx]:
            jx -= 1
        if jx > j and GRID[jx] >= entry_ep[i] + 105 * 60 and has[row, jx]:
            exit_ep[i], exit_px[i] = int(GRID[jx]), float(Cd[row, jx])
    P["entry_ep"], P["entry_px"], P["exit_ep"], P["exit_px"] = entry_ep, entry_px, exit_ep, exit_px
    with np.errstate(invalid="ignore", divide="ignore"):
        P["pnl"] = ((P.exit_px * (1 - FEE) * (1 - SLIP)) /
                    (P.entry_px * (1 + FEE) * (1 + SLIP)) - 1.0) * 100.0
        P["entry_gap_pct"] = (P.entry_px / P.ref_close - 1.0) * 100.0
    P["entry_delay_min"] = np.where(P.entry_ep > 0, (P.entry_ep - P.round_ep) / 60.0, np.nan)
    P["fillable"] = (P.pnl.notna() & (P.entry_gap_pct <= 0.5) & (P.entry_delay_min <= 15))
    P["round_kst"] = [datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%dT%H:%M") for t in P.round_ep]

    meta = dict(built_at_kst=datetime.now(KST).isoformat(timespec="seconds"), spec_id=spec["spec_id"],
                tag=a.tag, window=[W0, W1], rows=dict(A=int((P.pool == "A").sum()), B=int((P.pool == "B").sum())),
                days=int(P.day.nunique()), lgbm=lgb_info, z_calibration=zc, dev_days=DEV,
                entry_rule="회차 R 이후 첫 봉 시가(<=15분), 청산 진입+120분 이하 마지막 종가",
                cost_roundtrip_pct=round((1 - (1 - FEE) * (1 - SLIP)) * 2 * 100, 4),
                symbols=int(len(syms)), bars=int(len(bars)))
    P.to_pickle(os.path.join(OUT, "mix_pool_%s.pkl" % a.tag))
    json.dump(meta, open(os.path.join(OUT, "build_meta_%s.json" % a.tag), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    log(json.dumps(meta, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
