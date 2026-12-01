#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 일일개발 DDEV-20261127-01 — 2단계: '제때 관측한 후보' 순위 검증 (읽기 전용).

같은 후보군 · 같은 하루 알림 예산(20건) · 같은 슬롯(종목 30분 쿨다운) · 같은 비용·진입/청산 규칙에서
순위 방식만 바꿔 비교한다.

  R1_BASE   기존 EARLY_CAPTURE_R1 점수(score_A = -(rs15+rs60)*0.5 + (pos-0.15)*4)
  GAP       갭 단독(60분 하락폭이 큰 순)
  GAP_RS    갭+상대강도(갭 z + 15분 상대강도 z) — 상대강도가 판단 전에 계산 가능한 표본만
  GAP_ONLY_RSSUB  같은 표본에서의 갭 단독(공정 대조)
  LGBM      동결 LightGBM(research/.p45_shadow/fold_models.pkl fold3) 60분 급등확률 순 — 재현 가능 시
  RANDOM    무작위 순위(시드 20회 평균)
  ORACLE    사후 상한 참고(실현 MFE 순) — 판단에 쓸 수 없음, Recall 상한 설명용

필수 지표: 고유 급등 Recall@K(K=1·3·5·10·20) · 선행시간 · 예상 상승폭 오차 · 진입 가능률 ·
후보당/체결당 비용 차감 손익 · 상위 1·3·5건 제외 · 미포착 원인 5단계 분해.

읽기 전용: upbit_1m.db 는 1단계 산출물(cand.pkl)로만 쓰고, 여기서 DB 를 열지 않는다.
쓰기: research/.p92_rank/ 만.
"""
from __future__ import annotations

import json
import os
import pickle
import random
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p92_rank")
P89 = os.path.join(WS, "research", ".p89_p1")
FROZEN = os.path.join(WS, "research", ".p45_shadow", "fold_models.pkl")
KST = timezone(timedelta(hours=9))
W0, W1 = "2026-11-21", "2026-11-27"        # 영수증이 존재하는 구간
DEV_END = "2026-11-24"                      # DEV 11-21~23 / TEST 11-24~26
BUDGET, COOLDOWN, LATE_SEC = 20, 30, 300
CAND_COST = 0.1999
FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
            "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
            "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10", "f_market_med60",
            "f_log_tv_60m"]

os.makedirs(OUT, exist_ok=True)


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


def iso(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S")


# ─────────────────────────────── p45 특징 정의(그대로 복사) ───────────────────────────────
def roll_mean(a, w):
    cs = np.nancumsum(np.nan_to_num(a, nan=0.0), axis=1, dtype=np.float64)
    cnt = np.nancumsum(np.isfinite(a), axis=1, dtype=np.float64)
    s, c = cs.copy(), cnt.copy()
    s[:, w:] = cs[:, w:] - cs[:, :-w]
    c[:, w:] = cnt[:, w:] - cnt[:, :-w]
    return np.where(c > 0, s / np.maximum(c, 1), np.nan).astype(np.float32)


def roll_std(a, w):
    m = roll_mean(a, w)
    a2 = np.where(np.isfinite(a), a.astype(np.float64) ** 2, np.nan)
    m2 = roll_mean(a2, w)
    return np.sqrt(np.maximum(m2 - m.astype(np.float64) ** 2, 0)).astype(np.float32)


def roll_max(a, w):
    out = a.copy()
    for d in range(1, w):
        out[:, d:] = np.fmax(out[:, d:], a[:, :-d])
    out[:, :w - 1] = np.nan
    return out


def roll_min(a, w):
    out = a.copy()
    for d in range(1, w):
        out[:, d:] = np.fmin(out[:, d:], a[:, :-d])
    out[:, :w - 1] = np.nan
    return out


def roll_sum(a, w):
    cs = np.cumsum(np.nan_to_num(a, nan=0.0), axis=1, dtype=np.float64)
    out = np.empty_like(cs)
    out[:, :w] = cs[:, :w]
    out[:, w:] = cs[:, w:] - cs[:, :-w]
    return out.astype(np.float32)


def build_features(close, high, low, vol, grid, mkt_med60_row=None):
    """p45/p46 과 같은 정의. close 등은 (S,N) 정규 그리드(결측 NaN)."""
    feats = {}

    def ret(w):
        o = np.full_like(close, np.nan)
        o[:, w:] = close[:, w:] / np.where(close[:, :-w] > 0, close[:, :-w], np.nan) - 1.0
        return o

    feats["f_ret_5m"], feats["f_ret_15m"] = ret(5), ret(15)
    feats["f_ret_30m"], feats["f_ret_60m"] = ret(30), ret(60)
    for w in (5, 15, 60):
        hi, lo_ = roll_max(high, w), roll_min(low, w)
        feats["f_range_%dm" % w] = np.where(close > 0, (hi - lo_) / close, np.nan)
    volf = np.nan_to_num(vol, nan=0.0)
    vol5, vol15, vol60 = roll_sum(volf, 5), roll_sum(volf, 15), roll_sum(volf, 60)
    feats["f_rvol_15m"] = vol15 / np.where(vol60 > 0, vol60 / 4.0, np.nan)
    dv5, dv60 = roll_sum(close * volf, 5), roll_sum(close * volf, 60)
    feats["f_tv_accel"] = dv5 / np.where(dv60 > 0, dv60 / 12.0, np.nan)
    m60, s60 = roll_mean(volf, 60), roll_std(volf, 60)
    feats["f_z_vol_5m"] = np.where(s60 > 1e-9, (vol5 / 5.0 - m60) / np.where(s60 > 1e-9, s60, 1.0), np.nan)
    day_ids = (grid // 86400).astype(np.int64)
    day_hi = np.full_like(close, np.nan)
    day_lo = np.full_like(close, np.nan)
    for did in np.unique(day_ids):
        cols = np.where(day_ids == did)[0]
        if len(cols) < 2:
            continue
        day_hi[:, cols] = np.fmax.accumulate(high[:, cols], axis=1)
        day_lo[:, cols] = np.fmin.accumulate(low[:, cols], axis=1)
    feats["f_intraday_pos"] = (close - day_lo) / np.where(day_hi > day_lo, day_hi - day_lo, np.nan)
    feats["f_dist_day_high"] = np.where(day_hi > 0, close / day_hi - 1.0, np.nan)
    feats["f_dist_day_low"] = np.where(day_lo > 0, close / day_lo - 1.0, np.nan)
    feats["f_atr14_pct"] = roll_mean((high - low) / np.where(close > 0, close, np.nan), 14) * 100.0
    feats["f_price_log10"] = np.log10(np.where(close > 0, close, np.nan))
    feats["f_log_tv_60m"] = np.log10(np.maximum(roll_sum(close * volf, 60), 1.0))
    if mkt_med60_row is None:
        mm = np.nanmedian(feats["f_ret_60m"], axis=0)
        feats["f_market_med60"] = np.tile(mm[None, :], (close.shape[0], 1))
    else:
        feats["f_market_med60"] = np.tile(np.asarray(mkt_med60_row, dtype=np.float32)[None, :],
                                          (close.shape[0], 1))
    return feats


# ─────────────────────────────── 통계 ───────────────────────────────
def stats(pnls, seed=92, boot=1500):
    xs = [float(x) for x in pnls if x is not None and not (isinstance(x, float) and np.isnan(x))]
    n = len(xs)
    if not n:
        return {"n": 0}
    w = sum(1 for x in xs if x > 0)
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    rnd = random.Random(seed)
    ci = [None, None]
    if n >= 20:
        ms = []
        arr = np.array(xs, dtype="float64")
        for _ in range(boot):
            ms.append(float(arr[np.random.RandomState(rnd.randrange(1 << 30)).randint(0, n, n)].mean()))
        ms.sort()
        ci = [r(ms[int(0.025 * len(ms))], 4), r(ms[int(0.975 * len(ms)) - 1], 4)]
    srt = sorted(xs, reverse=True)
    return {"n": n, "wins": w, "win_rate": r(100 * w / n, 2), "mean_pct": r(np.mean(xs)),
            "median_pct": r(np.median(xs)), "sum_pct": r(sum(xs), 3),
            "pf": (r(g / l, 3) if l else None), "ci95": ci,
            "excl_top1": r(np.mean(srt[1:])) if n > 1 else None,
            "excl_top3": r(np.mean(srt[3:])) if n > 3 else None,
            "excl_top5": r(np.mean(srt[5:])) if n > 5 else None}


def take_daily(df, score_col, budget=BUDGET, cooldown=COOLDOWN):
    """하루 예산 20건(순위 높은 순) · 종목 30분 쿨다운. 반환: (선택 인덱스, 사유 dict)."""
    sel, reason = [], {}
    for day, g in df.groupby("day"):
        last, filled = {}, 0
        gg = g.sort_values([score_col, "ep"], ascending=[False, True], kind="mergesort")
        for i, row in gg.iterrows():
            if filled >= budget:
                reason[i] = "budget"
                continue
            sym, t = row["symbol"], int(row["entry_ep"] if row["entry_ep"] >= 0 else row["ep"])
            if sym in last and t - last[sym] < cooldown * 60:
                reason[i] = "cooldown"
                continue
            last[sym] = t
            filled += 1
            sel.append(i)
            reason[i] = "selected"
    return sel, reason


def capture(entries, events, key="entry_ep"):
    """고유 급등 사건 포착 — 진입이 [onset-60분, onset+5분] 안."""
    by = {}
    for sym, t in zip(entries["symbol"], entries[key]):
        by.setdefault(sym, []).append(int(t))
    cap, leads, hit = 0, [], set()
    for row in events.itertuples(index=False):
        arr = by.get(row.symbol, [])
        h = [x for x in arr if row.onset_ep - 3600 <= x <= row.onset_ep + LATE_SEC]
        if h:
            cap += 1
            hit.add((row.symbol, int(row.onset_ep)))
            pre = [row.onset_ep - x for x in h if x <= row.onset_ep]
            if pre:
                leads.append(min(pre) / 60.0)
    n_ev = int(len(events))
    return {"events": n_ev, "captured": cap,
            "recall_pct": r(100 * cap / max(n_ev, 1), 2),
            "capture_per_100_entries": r(100 * cap / max(len(entries), 1), 2),
            "lead_median_min": r(np.median(leads), 1) if leads else None,
            "lead_mean_min": r(np.mean(leads), 1) if leads else None,
            "lead_n": len(leads)}, hit


def recall_at_k(df_sel, events, score_col, ks=(1, 3, 5, 10, 20)):
    """하루 상위 K건(쿨다운 적용)만 알림을 보냈을 때의 고유 급등 Recall."""
    out = {}
    for K in ks:
        picks, _ = take_daily(df_sel, score_col, budget=K)
        sub = df_sel.loc[picks]
        cp, _ = capture(sub, events)
        out["K%d" % K] = {"alerts": int(len(sub)), "captured": cp["captured"],
                          "recall_pct": cp["recall_pct"],
                          "capture_per_100_entries": cp["capture_per_100_entries"],
                          "lead_median_min": cp["lead_median_min"]}
    return out



def auc_score(y, s):
    """순위 품질(AUC) — 점수로 '비용 차감 양성 거래'를 얼마나 위로 올리는가."""
    y = np.asarray(y, dtype="float64")
    s = np.asarray(s, dtype="float64")
    ok = np.isfinite(y) & np.isfinite(s)
    y, s = y[ok], s[ok]
    pos, neg = (y > 0), (y <= 0)
    n1, n0 = int(pos.sum()), int(neg.sum())
    if n1 == 0 or n0 == 0:
        return None
    order = np.argsort(s, kind="mergesort")
    ranks = np.empty(len(s), dtype="float64")
    ranks[order] = np.arange(1, len(s) + 1)
    # 동점 평균 순위
    sser = pd.Series(s)
    ranks = sser.rank(method="average").to_numpy()
    return float((ranks[pos].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0))


def spearman(x, y):
    x = pd.Series(x).rank(method="average")
    y = pd.Series(y).rank(method="average")
    if len(x) < 5:
        return None
    return float(np.corrcoef(x, y)[0, 1])


def expected_upside_walkforward(trades, day_list):
    """EXP_UP_MFE_WF1 재현 — 그 날 이전에 청산된 GEN3 거래의 MFE 중앙값(최소 50건)."""
    t = trades.dropna(subset=["mfe_pct"]).copy()
    t["exit_ep"] = pd.to_numeric(t["exit_ts_epoch"], errors="coerce")
    out = {}
    for d in day_list:
        d0 = int(datetime.fromisoformat(d + "T00:00:00").replace(tzinfo=KST).timestamp())
        prior = t[t.exit_ep < d0]
        vals = [float(x) for x in prior.mfe_pct if np.isfinite(x)]
        if len(vals) >= 50:
            out[d] = {"value_pct": r(float(np.median(vals)), 4), "basis_n": len(vals),
                      "state": "estimated", "version": "EXP_UP_MFE_WF1"}
        else:
            out[d] = {"value_pct": None, "basis_n": len(vals), "state": "unmeasured",
                      "version": "EXP_UP_MFE_WF1", "note": "표본<50 — 추정하지 않음"}
    return out


def decompose(events, cand_all, sel_df, cohort_note=""):
    """미포착 원인 5단계: 탐지 → 수신 → 예산/슬롯 → 발송(시점) → 체결.

    탐지 단계는 세분한다(당일 후보 없음 / 급등 뒤에야 후보 / 60분보다 이른 후보만).
    """
    cand_by = {}
    for x in cand_all.itertuples(index=False):
        cand_by.setdefault(x.symbol, []).append((int(x.ep), x.recv_state, x.fill))
    sel_by = {}
    for x in sel_df.itertuples(index=False):
        sel_by.setdefault(x.symbol, []).append((int(x.entry_ep), int(x.ep), x.fill))
    stages = {"captured": 0, "detection": 0, "receipt": 0, "budget_slot": 0, "dispatch": 0, "fill": 0}
    det_sub = {"no_candidate_that_day": 0, "only_after_onset": 0, "only_earlier_than_60m": 0}
    examples = {k: [] for k in stages}
    for row in events.itertuples(index=False):
        sym, on = row.symbol, int(row.onset_ep)
        # 0) 포착 — 알림·진입이 [onset-60분, onset+5분]
        sh = [(e_ep, ep0, fl) for (e_ep, ep0, fl) in sel_by.get(sym, [])
              if on - 3600 <= e_ep <= on + LATE_SEC]
        if sh:
            stages["captured"] += 1
            continue
        # 선택은 됐으나 발송이 늦거나 체결이 안 된 경우
        late = [(e_ep, ep0, fl) for (e_ep, ep0, fl) in sel_by.get(sym, [])
                if on - 3600 <= max(e_ep, ep0) <= on + 1800]
        if late and all(x[2] != "filled" or x[0] > on + LATE_SEC for x in late):
            filled_ok = any(x[2] == "filled" and x[0] <= on + LATE_SEC for x in late)
            if not filled_ok and all(x[2] == "filled" for x in late):
                stages["dispatch"] += 1
                if len(examples["dispatch"]) < 10:
                    examples["dispatch"].append({"symbol": sym, "onset": iso(on),
                                                 "alert_entry": iso(min(x[0] for x in late))})
            else:
                stages["fill"] += 1
                if len(examples["fill"]) < 10:
                    examples["fill"].append({"symbol": sym, "onset": iso(on),
                                             "states": sorted({x[2] for x in late})})
            continue
        day0 = (on + 9 * 3600) // 86400
        allc = cand_by.get(sym, [])
        dayc = [c for c in allc if ((c[0] + 9 * 3600) // 86400) == day0]
        cw = [c for c in allc if on - 3600 <= c[0] <= on - 60]
        if not cw:
            stages["detection"] += 1
            if not dayc:
                det_sub["no_candidate_that_day"] += 1
                key = "no_candidate_that_day"
            elif all(c[0] > on for c in dayc):
                det_sub["only_after_onset"] += 1
                key = "only_after_onset"
            else:
                det_sub["only_earlier_than_60m"] += 1
                key = "only_earlier_than_60m"
            if len(examples["detection"]) < 10:
                examples["detection"].append({"symbol": sym, "onset": iso(on), "why": key,
                                              "day_candidates": len(dayc)})
            continue
        tw = [x for x in cw if x[1] == "timely"]
        if not tw:
            stages["receipt"] += 1
            if len(examples["receipt"]) < 10:
                examples["receipt"].append({"symbol": sym, "onset": iso(on),
                                            "states": sorted({x[1] for x in cw})})
            continue
        stages["budget_slot"] += 1
        if len(examples["budget_slot"]) < 10:
            examples["budget_slot"].append({"symbol": sym, "onset": iso(on),
                                            "timely_cands": len(tw),
                                            "max_pool_rank_note": "같은 날 상위 20건 밖"})
    tot = max(sum(stages.values()), 1)
    return {"counts": stages,
            "share_pct": {k: r(100 * v / tot, 1) for k, v in stages.items()},
            "detection_sub": det_sub, "examples": examples, "cohort": cohort_note,
            "note": "포착은 알림·진입이 [onset-60분, onset+5분] 안일 때. 후보가 있어도 그 시점에 "
                    "쓸 수 없었으면 수신 단계, 쓸 수 있었으나 상위 20건 밖이면 예산/슬롯 단계."}


def main():
    cand = pd.read_pickle(os.path.join(OUT, "cand.pkl"))
    cand = cand[cand.day >= W0].copy()
    cand = cand[cand.day < W1].copy()
    cand["entry_ep"] = pd.to_numeric(cand.get("entry_ep"), errors="coerce").fillna(-1).astype("int64")
    cand["pnl"] = pd.to_numeric(cand.get("pnl"), errors="coerce")
    cand["mfe_pct"] = pd.to_numeric(cand.get("mfe_pct"), errors="coerce")
    cand = cand.reset_index(drop=True)
    cand["idx"] = np.arange(len(cand))
    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    ev = ev.assign(day=pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d"))
    ev = ev[(ev.day >= W0) & (ev.day < W1)].drop_duplicates(["symbol", "onset_ep"]).reset_index(drop=True)
    trades = pd.read_pickle(os.path.join(P89, "trades.pkl"))
    g3 = trades[trades.book == "GEN3"]
    log("candidates", len(cand), "unique events", len(ev),
        "days", cand.day.nunique())

    # ── LightGBM(동결 fold3) 점수 — 재현 가능할 때
    lgb_info = {"ok": False}
    try:
        import lightgbm  # noqa: F401
        with open(FROZEN, "rb") as f:
            fm = pickle.load(f)
        model = fm[3]
        med = np.asarray(model["med"], dtype="float64")
        lgb_info = {"ok": True, "fold": 3, "features": FEATURES,
                    "model": "LGBMClassifier(fold3, frozen 2026-11-21)"}
        # 시장 중앙값 ret60(분 단위) — f_market_med60
        import sqlite3
        up = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
        con = sqlite3.connect("file:%s?mode=ro" % up, uri=True, timeout=180)
        lo = int(datetime.fromisoformat(W0 + "T00:00:00").replace(tzinfo=KST).timestamp()) - 7200
        hi = int(datetime.fromisoformat(W1 + "T00:00:00").replace(tzinfo=KST).timestamp()) + 7200
        lo_s = datetime.fromtimestamp(lo, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        hi_s = datetime.fromtimestamp(hi, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        bars = pd.read_sql_query("select market, ts_utc, open, high, low, close, volume from candles_1m "
                                 "where ts_utc>=? and ts_utc<?", con, params=[lo_s, hi_s])
        con.close()
        bars["ep"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None)
                      .astype("datetime64[s]").astype("int64"))
        for c in ("open", "high", "low", "close", "volume"):
            bars[c] = bars[c].astype("float64")
        bars = bars.sort_values(["market", "ep"]).drop_duplicates(["market", "ep"])
        g0 = int(datetime.fromisoformat(W0 + "T00:00:00").replace(tzinfo=KST).timestamp())
        g1 = int(datetime.fromisoformat(W1 + "T00:00:00").replace(tzinfo=KST).timestamp())
        grid_all = np.arange(g0 - 7200, g1 + 7200, 60, dtype="int64")
        col = {int(t): i for i, t in enumerate(grid_all)}
        # 시장 중앙값(분 단위) — 종목별 ret60 을 모아 중앙값
        mkt_r60 = np.full(len(grid_all), np.nan, dtype="float32")
        vals = []
        for m, g in bars.groupby("market", sort=False):
            s = pd.Series(g["close"].to_numpy(dtype="float64"),
                          index=pd.to_datetime(g["ep"].to_numpy(), unit="s"))
            sr = (s / s.shift(60) - 1.0).dropna()
            vals.append(pd.DataFrame({"ep": (sr.index.view("int64") // 10 ** 9),
                                      "v": sr.to_numpy()}))
        vv = pd.concat(vals, ignore_index=True)
        med60 = vv.groupby("ep")["v"].median()
        for ep, v in med60.items():
            if ep in col:
                mkt_r60[col[ep]] = float(v)
        del vv, vals

        scores = {}
        for m, g in bars.groupby("market", sort=False):
            sub = cand[cand.symbol == m]
            if not len(sub):
                continue
            arr_c = np.full(len(grid_all), np.nan, dtype="float32")
            arr_h = np.full(len(grid_all), np.nan, dtype="float32")
            arr_l = np.full(len(grid_all), np.nan, dtype="float32")
            arr_v = np.full(len(grid_all), np.nan, dtype="float32")
            ci = np.array([col.get(int(t), -1) for t in g["ep"]], dtype="int64")
            ok = ci >= 0
            arr_c[ci[ok]] = g["close"].to_numpy(dtype="float32")[ok]
            arr_h[ci[ok]] = g["high"].to_numpy(dtype="float32")[ok]
            arr_l[ci[ok]] = g["low"].to_numpy(dtype="float32")[ok]
            arr_v[ci[ok]] = g["volume"].to_numpy(dtype="float32")[ok]
            # 결측 봉은 가격 ffill(거래 없음), 고/저는 그대로, 거래량 0
            s_c = pd.Series(arr_c).ffill().to_numpy(dtype="float32")
            s_v = np.nan_to_num(arr_v, nan=0.0)
            F = build_features(s_c[None, :], arr_h[None, :], arr_l[None, :], s_v[None, :],
                               grid_all, mkt_med60_row=mkt_r60)
            X = np.empty((len(sub), len(FEATURES)), dtype="float64")
            tcols = np.array([col.get(int(t), -1) for t in sub.ep], dtype="int64")
            for k, f in enumerate(FEATURES):
                colv = F[f][0]
                X[:, k] = np.where(tcols >= 0, colv[np.maximum(tcols, 0)], np.nan)
            good = np.isfinite(X[:, FEATURES.index("f_ret_5m")]) & \
                np.isfinite(X[:, FEATURES.index("f_ret_60m")])
            M = np.where(np.isfinite(X), X, med[None, :])
            p = model["gb"].predict_proba(M)[:, 1]
            p = np.where(good, p, np.nan)
            for i, v in zip(sub.idx.values, p):
                scores[int(i)] = float(v)
        cand["lgbm_p"] = cand["idx"].map(scores)
        lgb_info["scored"] = int(cand["lgbm_p"].notna().sum())
        lgb_info["scored_pct"] = r(100 * float(cand["lgbm_p"].notna().mean()), 1)
        log("lgbm scored", lgb_info["scored"], lgb_info["scored_pct"])
        del bars
    except Exception as exc:
        lgb_info = {"ok": False, "reason": "%s: %s" % (type(exc).__name__, str(exc)[:200])}
        cand["lgbm_p"] = np.nan
        log("lgbm unavailable", lgb_info)

    # ── 상대강도 계산 가능 표본(판단 전 시장 폭 충분)
    cand["rs_known"] = (cand.mkt_n15 >= 50) & (cand.mkt_n60 >= 50)
    cand["entry_gap_pct"] = np.where(cand["fill"] == "filled",
                                     (cand["entry_px"] / cand["close"] - 1.0) * 100.0, np.nan)
    cand["fillable"] = ((cand["fill"] == "filled") & (cand["entry_gap_pct"] <= 0.5)
                        & (cand["entry_delay_min"] <= 15))
    # ── 순위 점수(모두 '높을수록 우선')
    z = lambda s: (s - s.mean()) / (s.std() if s.std() else 1.0)
    cand["score_R1"] = (-(cand.rs15 + cand.rs60) * 0.5 + (cand.pos - 0.15) * 4)
    cand["score_GAP"] = -cand.ret60
    cand["score_GAP_RS"] = -(z(cand.ret60.fillna(cand.ret60.median())) +
                             z(cand.rs15.fillna(cand.rs15.median())))
    cand["score_ORACLE"] = cand.mfe_pct          # 사후 — 판단 불가(상한 참고용)
    cand["score_FIFO"] = -cand.ep.astype("float64")
    cand["score_RANDOM"] = np.nan
    cand["score_LGBM"] = cand.lgbm_p

    cohorts = {
        "T_timely": cand[cand.recv_state == "timely"],
        "TD_timely_delayed": cand[cand.recv_state.isin(["timely", "delayed"])],
        "ALL_receipt_window": cand,
    }
    arms = ["R1_BASE", "FIFO", "GAP", "GAP_RS", "LGBM", "RANDOM", "ORACLE"]
    colmap = {"R1_BASE": "score_R1", "FIFO": "score_FIFO", "GAP": "score_GAP", "GAP_RS": "score_GAP_RS",
              "LGBM": "score_LGBM", "RANDOM": "score_RANDOM", "ORACLE": "score_ORACLE"}

    exp_up = expected_upside_walkforward(g3, sorted(cand.day.unique()))
    res = {"meta": {
        "task_id": "DDEV-20261127-01", "built_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "window": [W0, W1], "dev": "2026-11-21~23", "test": "2026-11-24~26",
        "budget_per_day": BUDGET, "cooldown_min": COOLDOWN, "hold_min": 120,
        "cost_roundtrip_pct": CAND_COST, "late_allowance_sec": LATE_SEC,
        "capture_window": "진입이 사건 onset-60분 ~ onset+5분 안",
        "cohorts": {k: int(len(v)) for k, v in cohorts.items()},
        "unique_events": int(len(ev)),
        "lgbm": lgb_info,
        "expected_upside_model": exp_up,
        "scoring": "모든 팔이 같은 후보군·예산·쿨다운·비용·청산을 쓰고 순위 점수만 다르다. "
                   "RANDOM 은 시드 5회 평균, ORACLE 은 실현 MFE 순(사후, 판단 불가).",
    }, "cohorts": {}, "decomposition": {}}

    for cname, cdf in cohorts.items():
        cdf = cdf.copy()
        block = {"n_candidates": int(len(cdf)), "days": int(cdf.day.nunique()),
                 "by_day": {d: int(v) for d, v in cdf.day.value_counts().sort_index().items()},
                 "arms": {}}
        for a in arms:
            col = colmap[a]
            if a == "RANDOM":
                runs = []
                for seed in range(5):
                    d2 = cdf.copy()
                    rnd = np.random.RandomState(seed)
                    d2["score_RANDOM"] = rnd.rand(len(d2))
                    sel, reason = take_daily(d2, "score_RANDOM")
                    runs.append({"sel": sel, "df": d2, "reason": reason})
                per = []
                for run in runs:
                    s = run["df"].loc[run["sel"]]
                    cp, _ = capture(s, ev)
                    st = stats(s["pnl"].dropna().tolist())
                    per.append({"alerts": int(len(s)), "fills": int((s["fill"] == "filled").sum()),
                                "recall_pct": cp["recall_pct"], "mean_pnl": st.get("mean_pct"),
                                "captured": cp["captured"],
                                "fillable_pct": r(100.0 * float(s["fillable"].mean()), 2),
                                "net_per_candidate_pct": r(float(s.loc[s.fill == "filled", "pnl"]
                                                                 .fillna(0).sum()) / max(len(d2), 1), 5),
                                "recall_at_k": {k: v["recall_pct"] for k, v in
                                                recall_at_k(d2, ev, "score_RANDOM").items()},
                                "auc": r(auc_score((d2.pnl > 0).astype(int).to_numpy(),
                                                   d2["score_RANDOM"].to_numpy()), 4)})
                block["arms"]["RANDOM"] = {"runs": per,
                                           "mean_over_runs": {
                                               k: r(np.mean([p[k] for p in per]), 3)
                                               for k in ("alerts", "fills", "recall_pct", "mean_pnl",
                                                         "captured", "fillable_pct",
                                                         "net_per_candidate_pct")},
                                           "recall_at_k_mean": {
                                               k: r(np.mean([p["recall_at_k"][k] for p in per]), 2)
                                               for k in per[0]["recall_at_k"]},
                                           "auc_mean": r(np.mean([p["auc"] for p in per
                                                                  if p["auc"] is not None]), 4)}
                continue
            if a == "LGBM" and cdf["score_LGBM"].notna().sum() < 30:
                block["arms"]["LGBM"] = {"skipped": "모델 점수 부족(%d)" % int(cdf["score_LGBM"].notna().sum())}
                continue
            d2 = cdf[cdf[col].notna()].copy()
            if not len(d2):
                block["arms"][a] = {"skipped": "점수 없음"}
                continue
            if a == "GAP_RS":
                d2 = d2[d2.rs_known].copy()
                if len(d2) < 30:
                    block["arms"][a] = {"skipped": "상대강도 표본 부족(%d)" % len(d2)}
                    continue
            sel, reason = take_daily(d2, col)
            s = d2.loc[sel].copy()
            fills = s[s["fill"] == "filled"]
            cp, hits = capture(s, ev)
            st = stats(fills["pnl"].dropna().tolist())
            # 후보당 손익(모집단 분모) — 미체결 0
            st["net_per_candidate_pct"] = r(float(fills["pnl"].fillna(0).sum()) / max(len(d2), 1), 5)
            st["candidates_denominator"] = int(len(d2))
            st["alerts_per_day"] = r(len(s) / max(d2.day.nunique(), 1), 2)
            st["fill_rate_pct"] = r(100.0 * len(fills) / max(len(s), 1), 2)
            st["candidate_fill_rate_pct"] = r(100.0 * float((d2["fill"] == "filled").mean()), 2)
            st["entry_gap_median_pct"] = r(float(fills["entry_gap_pct"].median())) if len(fills) else None
            st["entry_gap_p90_pct"] = r(float(fills["entry_gap_pct"].quantile(0.9))) if len(fills) else None
            st["entry_delay_median_min"] = r(float(fills["entry_delay_min"].median()), 1) if len(fills) else None
            st["fillable_alerts_pct"] = r(100.0 * float(s["fillable"].mean()), 2)
            st["fillable_candidates_pct"] = r(100.0 * float(d2["fillable"].mean()), 2)
            st["capture"] = cp
            st["recall_at_k"] = recall_at_k(d2, ev, col)
            # ── 비용 차감 양성 거래의 '순위 지표'(Recall 과 분리해 기록)
            pn = d2[d2.pnl.notna()]
            wins = (pn.pnl > 0).astype(int)
            base_rate = r(100.0 * float(wins.mean()), 2) if len(pn) else None
            prec = {}
            for K in (5, 10, 20):
                selK, _ = take_daily(d2, col, budget=K)
                sk = d2.loc[selK]
                fk = sk[sk.fill == "filled"]
                if len(fk):
                    p5 = float((fk.pnl > 0).mean())
                    prec["K%d" % K] = {
                        "alerts": int(len(sk)), "fills": int(len(fk)),
                        "positive_pct": r(100 * p5, 1),
                        "mean_pnl_pct": r(float(fk.pnl.mean())),
                        "sum_pnl_pct": r(float(fk.pnl.sum()), 2),
                        "lift_vs_base": (r(p5 / (wins.mean() or np.nan), 2)
                                         if len(pn) and wins.mean() > 0 else None)}
            st["positive_trade_rank"] = {
                "definition": "비용 차감 pnl>0 인 체결의 비율(정밀도)을 상위 K 알림에서 측정 — 급등 포착률(Recall)과 다른 지표",
                "cohort_base_rate_pct": base_rate,
                "precision_at": prec,
                "auc_score_vs_positive": r(auc_score(wins.to_numpy(), pn[col].to_numpy()), 4),
                "spearman_score_vs_pnl": r(spearman(pn[col], pn.pnl), 4),
                "winner_mean_rank_pct": (r(float(pd.Series(pn[col]).rank(pct=True)[pn.pnl > 0].mean() * 100), 1)
                                         if len(pn) and (pn.pnl > 0).any() else None),
                "n_candidates_with_pnl": int(len(pn)),
            }
            st["reasons"] = {k: sum(1 for v in reason.values() if v == k)
                             for k in set(reason.values())}
            # 예상 상승폭 오차 — 판단 시점 walk-forward 추정 vs 실현 MFE
            errs, rows = [], []
            for x in fills.itertuples(index=False):
                e = exp_up.get(x.day, {})
                if e.get("state") != "estimated" or x.mfe_pct is None or not np.isfinite(x.mfe_pct):
                    continue
                err = float(x.mfe_pct) - float(e["value_pct"])
                errs.append(err)
                rows.append({"symbol": x.symbol, "day": x.day, "exp_pct": e["value_pct"],
                             "actual_mfe_pct": r(x.mfe_pct), "err_pct": r(err)})
            st["expected_upside_error"] = {
                "n": len(errs), "median_err_pct": r(np.median(errs)) if errs else None,
                "median_abs_err_pct": r(np.median(np.abs(errs))) if errs else None,
                "mean_err_pct": r(np.mean(errs)) if errs else None,
                "share_actual_lt_exp_pct": (r(100 * sum(1 for e in errs if e < 0) / len(errs), 1)
                                            if errs else None),
                "samples": rows[:25],
            }
            # DEV/TEST 분해
            for wname in ("dev", "test"):
                isdev = wname == "dev"
                sw = s[(s.day < DEV_END) == isdev]
                fw = fills[(fills.day < DEV_END) == isdev]
                stw = stats(fw["pnl"].dropna().tolist())
                evw = ev[(ev.day < DEV_END) == isdev]
                cpw, _ = capture(sw, evw)
                st[wname] = {"fills": int(len(fw)), "mean_pct": stw.get("mean_pct"),
                             "n": stw.get("n"), "ci95": stw.get("ci95"),
                             "recall_pct": cpw["recall_pct"], "captured": cpw["captured"],
                             "events": cpw["events"],
                             "excl_top3": stw.get("excl_top3")}
            block["arms"][a] = st
        # 공정 대조: GAP 을 GAP_RS 표본(상대강도 계산 가능)에서
        rssub = cdf[cdf.rs_known].copy()
        if len(rssub) >= 30:
            sel, _ = take_daily(rssub, "score_GAP")
            s = rssub.loc[sel]
            fl = s[s["fill"] == "filled"]
            st = stats(fl["pnl"].dropna().tolist())
            cp, _ = capture(s, ev)
            st["capture"] = cp
            st["net_per_candidate_pct"] = r(float(fl["pnl"].fillna(0).sum()) / max(len(rssub), 1), 5)
            st["candidates_denominator"] = int(len(rssub))
            st["fill_rate_pct"] = r(100.0 * len(fl) / max(len(s), 1), 2)
            st["recall_at_k"] = recall_at_k(rssub, ev, "score_GAP")
            block["arms"]["GAP_ONLY_RSSUB"] = st
        res["cohorts"][cname] = block
        # 5단계 분해 — 코호트별, 팔별 선택 기준
        for arm_name in ("R1_BASE", "GAP_RS", "LGBM", "ORACLE"):
            acol = colmap[arm_name]
            adf = cdf[cdf[acol].notna()]
            if len(adf) < 30:
                continue
            asel, _ = take_daily(adf, acol)
            res["decomposition"][cname + "|" + arm_name] = decompose(
                ev, cand, adf.loc[asel], "%s · %s 순위" % (cname, arm_name))
        log("cohort", cname, "done")

    # 전체 파이프라인 기준(순위 무관) 미포착 분해 — 예산 20 가정의 R1_BASE 팔
    json.dump(res, open(os.path.join(OUT, "eval.json"), "w"), ensure_ascii=False, indent=1, default=str)
    log("saved eval.json")
    for cname, blk in res["cohorts"].items():
        for a, st in blk["arms"].items():
            if "mean_pct" in st:
                log("%-18s %-15s n=%4s mean=%8s sum=%8s fill%%=%6s recall=%5s%% cand/fill=%s" % (
                    cname, a, st.get("n"), st.get("mean_pct"), st.get("sum_pct"),
                    st.get("fill_rate_pct"), st["capture"]["recall_pct"],
                    st.get("net_per_candidate_pct")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
