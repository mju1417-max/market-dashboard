#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p65_multi_horizon_tracker.py — 65차 트랙A 항목4·5·(6 일부).

5분 주기 전종목 평가(연구 전용, 일반 Python) + 다중기간 예측 + 전수 추천 추적 원장(SQLite).

설계
  · 데이터: 64차 공식 90일 1분봉(`research/.p64_long_data`, 읽기 전용) + 교정된 후보·특징
    (`research/.p65_track_a/after`, 인과 교정 (a)(b)(c) 적용, δ=194초 실측 중앙)
  · 기간: 2h/6h/24h/72h · 목표: +5/+10/+20% · 위험: -3% 먼저 도달(하락 우선)
  · 모델: LightGBM(이진 분류 12 + 하락우선 4 + 회귀 12 + 도달시간 4). DEV 학습 → VAL 보정
    → OOS(재사용, 승격 판정 금지) 평가. 확률은 전부 `RESEARCH_UNCALIBRATED`로 표기한다.
  · 원장: `research/.p65_track_a/recommendation_ledger.db`
      rounds / root_events / recommendations / predictions / outcomes / drop_tracking / retention
    · 연속 추천은 root_event_id로 연결하고, 매 회차 예측값은 predictions에 별도 저장.
    · 상태 NEW/HOLD/STRENGTHENED/WEAKENED/DROPPED, 추천 후 현재·최고·최저 상승률, 목표 도달,
      예측오차. DROPPED 이후에도 최초 포착+72h까지 추적(PENDING_72H vs CONFIRMED_72H).
  · 재생: 최근 5일(2026-11-17T00:00Z~11-21T23:55Z)을 5분 간격으로 시간순 재생.
    11-17 20:41Z 이후는 운영 수집기 `bar_receipts`의 **실측 수신시각**으로 "그 시점에 실제로
    알 수 있었던 봉"만 사용(OBSERVED), 그 이전은 REPLAY_DELAY_ASSUMED=194초.

경계: 운영 DB mode=ro · 주문/예약 0 · 기존 수집기·동결전략·예산·모의투자 코드 무수정.

CLI
  python3 research/p65_multi_horizon_tracker.py --stage model --group hit|d3|reg|time
  python3 research/p65_multi_horizon_tracker.py --stage replay
  python3 research/p65_multi_horizon_tracker.py --stage summary
"""
from __future__ import annotations

import argparse
import glob
import json
import math
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

import p65_causal_fix as core

ROOT = Path("<WORKSPACE>/research")
DATA = core.DATA
OUT = core.OUT
MODELS = OUT / "models"
LEDGER = OUT / "recommendation_ledger.db"
OP_DB = core.OP_DB
KST = timezone(timedelta(hours=9))
UTC = timezone.utc

HORIZONS = core.HORIZONS                 # 120 / 360 / 1440 / 4320 분
LEVELS = core.LEVELS                     # 5 / 10 / 20 %
FEATS = list(core.FEATURES)
DELAY_BASE = core.DELAY_BASE             # 194초 = bar_receipts 실측 중앙
MODEL_VERSION = "p65_multiH_lgbm_v1"
COST_VERSION = "trackA_base_63.25bp"
SAMPLE_DEV = 450_000

REPLAY_START = "20261117"                # UTC 일
REPLAY_END = "20261121"
TICK_STEP = 5
TOP_K = 25                               # 회차당 최대 추천 수
SCORE_H = 1440                           # 주 점수 = 24h +5% 확률
SCORE_Q = 0.95                           # VAL 분위 임계
STRENGTHEN_BAND = 0.10
COOLDOWN_HOLD = 1                        # 추천 유지 판정 없음(상태는 매 회차 계산)
TRACK_MAX_MIN = 4320                     # 최초 포착 후 72h까지 추적


def now_kst():
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def kst(epoch: float) -> str:
    return datetime.fromtimestamp(int(epoch), tz=KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def jsave(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=core._jd), encoding="utf-8")
    tmp.replace(p)


def r4(x, d=4):
    return core.r4(x, d)


# ══════════════════════════════════════════════════ 학습 데이터
LABELS = []
for _H in HORIZONS:
    LABELS += [f"hit{lv}_{_H}" for lv in LEVELS] + [f"d3_{_H}", f"mfe{_H}", f"mae{_H}",
                                                    f"r{_H}", f"t5_{_H}"]


def load_ds(need_labels=True):
    import polars as pl
    files = sorted(glob.glob(str(OUT / "after" / "cand_*.parquet")))
    cols = ["ts", "market", "slot", "px", "cost_bps", "elig_d194"]
    cols += [f"f_d{DELAY_BASE}_{k}" for k in FEATS]
    if need_labels:
        cols += LABELS
    lf = pl.scan_parquet(files).select([pl.col(c) for c in cols]).filter(pl.col("elig_d194") == 1)
    return lf.collect()


def split_masks(day):
    return core.split_masks_purged(day)


# ══════════════════════════════════════════════════ 모델 학습
def stage_model(group: str):
    import lightgbm as lgb
    t0 = time.monotonic()
    MODELS.mkdir(parents=True, exist_ok=True)
    MF = MODELS / "model_p65.json"
    state = json.loads(MF.read_text()) if MF.exists() else {"version": MODEL_VERSION, "groups": {}}
    df = load_ds()
    ts = df["ts"].to_numpy()
    day = core.day_index_of(ts)
    masks = split_masks(day)
    cost = df["cost_bps"].to_numpy().astype(np.float64)
    X = df[[f"f_d{DELAY_BASE}_{k}" for k in FEATS]].to_numpy().astype(np.float32)
    mD = masks["DEV"]
    mV = masks["VAL"]
    mO = masks["OOS"]
    # 학습 표본(고정 시드) — 2코어 환경에서 32개 모델을 감당하기 위한 크기
    if int(mD.sum()) > SAMPLE_DEV:
        rng = np.random.default_rng(65)
        pick = np.where(mD)[0]
        keep = rng.choice(pick, size=SAMPLE_DEV, replace=False)
        mD = np.zeros(len(ts), dtype=bool)
        mD[np.sort(keep)] = True
    res = {}
    if group == "hit":
        for H in HORIZONS:
            for lv in LEVELS:
                key = f"hit{lv}_{H}"
                y = df[key].to_numpy().astype(np.int8)
                gb = lgb.LGBMClassifier(n_estimators=100, learning_rate=0.08, num_leaves=31,
                                        min_child_samples=300, subsample=0.8,
                                        colsample_bytree=0.8, n_jobs=2, random_state=65, verbose=-1)
                gb.fit(X[mD], y[mD])
                gb.booster_.save_model(str(MODELS / f"{key}.txt"))
                pv = gb.predict_proba(X[mV])[:, 1]
                po = gb.predict_proba(X[mO])[:, 1]
                # VAL 등분위 보정표(10구간)
                qs = np.quantile(pv, np.linspace(0, 1, 11)); qs[0], qs[-1] = -1, 2
                bins = np.clip(np.digitize(pv, qs[1:-1]), 0, 9)
                calib = []
                for b in range(10):
                    mm = bins == b
                    calib.append({"bin": b, "n": int(mm.sum()), "pred": r4(float(pv[mm].mean())),
                                  "obs": r4(float(y[mV][mm].mean()))} if mm.any() else None)
                res[key] = {"n_dev": int(mD.sum()), "base_dev": r4(float(y[mD].mean())),
                            "base_val": r4(float(y[mV].mean())), "base_oos": r4(float(y[mO].mean())),
                            "auc_dev": r4(core._auc(y[mD], gb.predict_proba(X[mD])[:, 1])),
                            "auc_val": r4(core._auc(y[mV], pv)), "auc_oos": r4(core._auc(y[mO], po)),
                            "brier_val": r4(float(np.mean((pv - y[mV]) ** 2))),
                            "brier_oos": r4(float(np.mean((po - y[mO]) ** 2))),
                            "calib_val": calib,
                            "val_quantiles": [r4(float(q)) for q in np.quantile(pv, [.5, .9, .95, .99])]}
                del pv, po, y
                state["groups"].setdefault(group, {})[key] = res[key]
                state["built_kst"] = now_kst()
                jsave(MF, state)
                print(json.dumps({"model": key, "auc_val": res[key]["auc_val"],
                                  "auc_oos": res[key]["auc_oos"]}, ensure_ascii=False), flush=True)
    elif group == "d3":
        for H in HORIZONS:
            key = f"d3_{H}"
            y = df[key].to_numpy().astype(np.int8)
            gb = lgb.LGBMClassifier(n_estimators=100, learning_rate=0.08, num_leaves=31,
                                    min_child_samples=300, subsample=0.8, colsample_bytree=0.8,
                                    n_jobs=2, random_state=65, verbose=-1)
            gb.fit(X[mD], y[mD])
            gb.booster_.save_model(str(MODELS / f"{key}.txt"))
            res[key] = {"base_val": r4(float(y[mV].mean())), "base_oos": r4(float(y[mO].mean())),
                        "auc_val": r4(core._auc(y[mV], gb.predict_proba(X[mV])[:, 1])),
                        "auc_oos": r4(core._auc(y[mO], gb.predict_proba(X[mO])[:, 1]))}
            state["groups"].setdefault(group, {})[key] = res[key]
            state["built_kst"] = now_kst()
            jsave(MF, state)
            print(json.dumps({"model": key, **{k: res[key][k] for k in ("auc_val", "auc_oos")}},
                             ensure_ascii=False), flush=True)
    elif group == "reg":
        for H in HORIZONS:
            for key, clip in ((f"mfe{H}", (-20, 60)), (f"mae{H}", (-80, 20)), (f"r{H}", (-90, 90))):
                y = np.clip(df[key].to_numpy().astype(np.float32), clip[0], clip[1])
                ok = np.isfinite(y)
                gb = lgb.LGBMRegressor(n_estimators=100, learning_rate=0.08, num_leaves=31,
                                       min_child_samples=300, subsample=0.8, colsample_bytree=0.8,
                                       n_jobs=2, random_state=65, verbose=-1)
                gb.fit(X[mD & ok], y[mD & ok])
                gb.booster_.save_model(str(MODELS / f"{key}.txt"))
                pv = gb.predict(X[mV & ok]) * 100.0; po = gb.predict(X[mO & ok]) * 100.0
                yv = y[mV & ok] * 100; yo = y[mO & ok] * 100
                res[key] = {"mae_val_pct_point": r4(float(np.mean(np.abs(pv - yv)))),
                            "mae_oos_pct_point": r4(float(np.mean(np.abs(po - yo)))),
                            "bias_val_pct_point": r4(float(np.mean(pv - yv))),
                            "bias_oos_pct_point": r4(float(np.mean(po - yo))),
                            "y_mean_pct": r4(float(yv.mean()))}
                del pv, po
                state["groups"].setdefault(group, {})[key] = res[key]
                state["built_kst"] = now_kst()
                jsave(MF, state)
                print(json.dumps({"model": key, "mae_val": res[key]["mae_val_pct_point"]},
                                 ensure_ascii=False), flush=True)
    elif group == "time":
        for H in HORIZONS:
            key = f"t5_{H}"
            y = df[key].to_numpy().astype(np.float32)
            ok = (y >= 0)
            y = np.where(ok, y, H)
            gb = lgb.LGBMRegressor(n_estimators=150, learning_rate=0.06, num_leaves=31,
                                   min_child_samples=300, subsample=0.8, colsample_bytree=0.8,
                                   n_jobs=2, random_state=65, verbose=-1)
            hit = ok
            gb.fit(X[mD & hit], y[mD & hit])
            gb.booster_.save_model(str(MODELS / f"{key}.txt"))
            pv = gb.predict(X[mV & hit])
            resid = y[mV & hit] - np.clip(pv, 0, H)
            res[key] = {"n_dev_hit": int((mD & hit).sum()),
                        "median_hit_min_val": r4(float(np.median(y[mV & hit]))),
                        "resid_q": [r4(float(q)) for q in np.quantile(resid, [.10, .25, .50, .75, .90])],
                        "mae_val_min": r4(float(np.mean(np.abs(resid))))}
            state["groups"].setdefault(group, {})[key] = res[key]
            state["built_kst"] = now_kst()
            jsave(MF, state)
            print(json.dumps({"model": key, "resid_q": res[key]["resid_q"]}, ensure_ascii=False), flush=True)
    state["built_kst"] = now_kst()
    state["cost_bps_mean"] = COST_VERSION
    state["delay_base_s"] = DELAY_BASE
    jsave(MF, state)
    print(json.dumps({"stage": "model", "group": group, "n": len(res),
                      "elapsed_s": round(time.monotonic() - t0, 1)}, ensure_ascii=False))


# ══════════════════════════════════════════════════ 수신시각
def load_receipts():
    """운영 수집기 bar_receipts(읽기 전용).
    market → {bar: 봉 시작분 오름차순, rv_by_bar: 그 봉의 실측 수신 epoch,
              rv: 수신시각 오름차순, cm: 그때까지 도착한 최신 봉(bar)의 누적최대}"""
    con = sqlite3.connect(f"file:{OP_DB}?mode=ro", uri=True)
    rows = con.execute("SELECT market, bar_ts, received_at FROM bar_receipts").fetchall()
    con.close()
    out = {}
    for mk, bt, ra in rows:
        out.setdefault(mk, []).append(((bt - core.MIN0) // 60, ra))
    res = {}
    for mk, lst in out.items():
        arr = np.array(sorted(lst, key=lambda x: x[0]), dtype=np.int64)
        order = np.argsort(arr[:, 1], kind="stable")
        res[mk] = {"bar": arr[:, 0], "rv_by_bar": arr[:, 1],
                   "rv": arr[order, 1], "cm": np.maximum.accumulate(arr[order, 0])}
    return res


def receipt_stats(rec):
    d = []
    for mk, d_ in rec.items():
        lag = d_["rv_by_bar"] - (core.MIN0 + (d_["bar"] + 1) * 60)
        d.append(lag)
    d = np.concatenate(d).astype(float)
    return {"n": int(len(d)), "p50_s": r4(float(np.percentile(d, 50)), 1),
            "p90_s": r4(float(np.percentile(d, 90)), 1),
            "share_gt_60s": r4(float((d > 60).mean())),
            "share_gt_300s": r4(float((d > 300).mean()))}


# ══════════════════════════════════════════════════ 재생
def model_paths():
    return {p.stem: p for p in MODELS.glob("*.txt")}


def load_models():
    import lightgbm as lgb
    return {k: lgb.Booster(model_file=str(v)) for k, v in model_paths().items()}


def replay_symbol(mk, sub, ctx, slot, cost_bps, ticks, rec, model):
    A = core.prepare_arrays(sub.sort("ts"))
    if A is None:
        return None
    A["spH"] = core.sparse_table(A["hf"], np.maximum)
    A["spL"] = core.sparse_table(A["lf"], np.minimum)
    A["spN"] = core.sparse_table(-A["lf"], np.maximum)
    core.add_static(A, ctx)
    has, Cf, C, O = A["has"], A["Cf"], A["C"], A["O"]
    T = core.MIN0 + ticks * 60
    ceil_d = int(math.ceil(DELAY_BASE / 60.0))
    at_assumed = ticks - 1 - ceil_d
    src = np.zeros(len(ticks), dtype=np.int8)      # 0=ASSUMED, 1=OBSERVED
    at = at_assumed.copy()
    recv_arr = np.full(len(ticks), np.nan)
    if rec is not None:
        rv, cm, bar = rec["rv"], rec["cm"], rec["bar"]
        j = np.searchsorted(rv, T, side="right") - 1
        okj = j >= 0
        at_obs = np.where(okj, cm[np.maximum(j, 0)], -10 ** 6)
        at = np.where(at_obs >= 0, at_obs, at_assumed)
        src = (at_obs >= 0).astype(np.int8)
        kb = np.searchsorted(bar, at)
        kbc = np.minimum(kb, len(bar) - 1)
        okb = (kb < len(bar)) & (bar[kbc] == at)
        recv_arr = np.where(okb, rec["rv_by_bar"][kbc].astype(float), np.nan)
    at = np.clip(at, 100, core.NMIN - 2)
    haspos = np.where(has)[0]
    # 실제 사용 가능한 마지막 봉(체결 있는 분)
    j2 = np.searchsorted(haspos, at, side="right") - 1
    okj2 = j2 >= 0
    k_at = np.where(okj2, haspos[np.maximum(j2, 0)], at)
    ok_hist = k_at >= core.GATE["hist_min"]
    tv60 = A["cs_tv"][k_at + 1] - A["cs_tv"][k_at + 1 - 60]
    fill60 = A["cs_has"][k_at + 1] - A["cs_has"][k_at + 1 - 60]
    gate = (np.isfinite(Cf[k_at]) & (C[k_at] >= core.GATE["min_price"]) & ok_hist
            & (tv60 >= core.GATE["min_tv60"]) & (fill60 >= core.GATE["min_fill60"]))
    if not gate.any():
        return None
    idx = np.where(gate)[0]
    kk = k_at[idx]
    F = core.feature_block(A, kk, ctx, slot, cost_bps)
    X = np.stack([F[f] for f in FEATS], axis=1).astype(np.float32)
    pred = {}
    for H in HORIZONS:
        for lv in LEVELS:
            pred[f"hit{lv}_{H}"] = model[f"hit{lv}_{H}"].predict(X)
        pred[f"d3_{H}"] = model[f"d3_{H}"].predict(X)
        for key in (f"mfe{H}", f"mae{H}", f"r{H}"):
            pred[key] = model[key].predict(X)
        pred[f"t5_{H}"] = model[f"t5_{H}"].predict(X)
    # 진입 기준가: 결정 이후 첫 체결 봉 시가(라벨과 동일 규약)
    j3 = np.searchsorted(haspos, ticks[idx], side="left")
    ok3 = j3 < len(haspos)
    e = np.where(ok3, haspos[np.minimum(j3, len(haspos) - 1)], -1)
    fill_px = np.where(ok3, O[np.maximum(e, 0)], np.nan)
    now_px = Cf[kk]
    out = {"tick": ticks[idx], "at_min": kk, "px": now_px, "fill_px": fill_px,
           "src": src[idx], "recv": recv_arr[idx], "cost_bps": np.full(len(idx), cost_bps)}
    for k, v in pred.items():
        out[k] = v
    return out


def stage_replay(verbose=True):
    t0 = time.monotonic()
    meta = json.loads((OUT / "ctx_meta.json").read_text())
    mks = meta["universe"]
    ctx = core.load_ctx(mks)
    cost, cost_sha, cost_mean = core.load_costs()
    model = load_models()
    mf = json.loads((MODELS / "model_p65.json").read_text())
    thr = float(mf["groups"]["hit"][f"hit5_{SCORE_H}"]["val_quantiles"][2])  # VAL p95
    rec = load_receipts()
    rst = receipt_stats(rec)
    d0 = core.DAY_LIST.index(REPLAY_START)
    d1 = core.DAY_LIST.index(REPLAY_END)
    ticks = np.arange(d0 * 1440, (d1 + 1) * 1440, TICK_STEP)
    rows = []
    import polars as pl
    for bi, fp in enumerate(sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet")))):
        df = pl.read_parquet(fp)
        for sub in df.partition_by("market"):
            mk = sub["market"][0]
            got = replay_symbol(mk, sub, ctx, mks.index(mk), cost[mk]["base_bps"], ticks, rec.get(mk), model)
            if got is None:
                continue
            got["market"] = np.full(len(got["tick"]), mk)
            rows.append(pl.DataFrame({k: v for k, v in got.items()}))
        if verbose:
            print(json.dumps({"stage": "replay-features", "batch": bi,
                              "elapsed_s": round(time.monotonic() - t0, 1)}, ensure_ascii=False), flush=True)
    R = pl.concat(rows, how="diagonal_relaxed")
    R.write_parquet(OUT / "replay_rows.parquet", compression="zstd")
    jsave(OUT / "replay_meta.json", {
        "ticks": int(len(ticks)), "rows": int(R.height), "markets": int(R["market"].n_unique()),
        "tick_start_kst": kst(core.MIN0 + ticks[0] * 60), "tick_end_kst": kst(core.MIN0 + ticks[-1] * 60),
        "score_threshold": thr, "score_threshold_source": f"VAL p95 of hit5_{SCORE_H}",
        "receipt_stats": rst, "delay_base_s": DELAY_BASE,
        "observed_share": r4(float((R["src"] == 1).mean())), "built_kst": now_kst(),
        "elapsed_s": round(time.monotonic() - t0, 1)})
    print(json.dumps({"stage": "replay", "rows": int(R.height), "threshold": r4(thr),
                      "observed_share": r4(float((R["src"] == 1).mean())),
                      "elapsed_s": round(time.monotonic() - t0, 1)}, ensure_ascii=False))


# ══════════════════════════════════════════════════ 원장(SQLite)
DDL = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS rounds(
  round_id INTEGER PRIMARY KEY, as_of_ts INTEGER, as_of_kst TEXT,
  n_eval INTEGER, n_recommended INTEGER, n_new INTEGER, n_hold INTEGER,
  n_strengthened INTEGER, n_weakened INTEGER, n_dropped INTEGER,
  model_version TEXT, cost_version TEXT, score_threshold REAL,
  receive_observed_share REAL);
CREATE TABLE IF NOT EXISTS root_events(
  root_event_id TEXT PRIMARY KEY, market TEXT, first_round_id INTEGER,
  first_seen_ts INTEGER, first_seen_kst TEXT, first_price REAL,
  n_rounds INTEGER, last_round_id INTEGER, dropped_ts INTEGER, tracking_state TEXT,
  target_hit INTEGER, prev_root_event_id TEXT, model_version TEXT);
CREATE TABLE IF NOT EXISTS recommendations(
  rec_id INTEGER PRIMARY KEY, round_id INTEGER, root_event_id TEXT, market TEXT,
  status TEXT, score REAL, prev_score REAL, price REAL,
  cur_gain_pct REAL, peak_gain_pct REAL, worst_gain_pct REAL, target_hit INTEGER,
  rounds_in_run INTEGER, first_seen_kst TEXT, first_price REAL, fill_px REAL,
  data_lag_sec INTEGER, bar_receive_kst TEXT, receive_at_source TEXT);
CREATE TABLE IF NOT EXISTS predictions(
  pred_id INTEGER PRIMARY KEY, rec_id INTEGER, round_id INTEGER, root_event_id TEXT,
  market TEXT, horizon_min INTEGER, as_of_kst TEXT, price REAL,
  p_up5 REAL, p_up10 REAL, p_up20 REAL, exp_mfe_pct REAL, exp_end_ret_pct REAL,
  exp_mae_pct REAL, p_down_first REAL,
  t_hit_p25_min INTEGER, t_hit_p50_min INTEGER, t_hit_p75_min INTEGER,
  exp_net_end_pct REAL, exp_net_tp5sl3_pct REAL,
  conf_score REAL, calib_status TEXT, calib_note TEXT,
  latest_bar_kst TEXT, bar_receive_kst TEXT, data_lag_sec INTEGER, receive_at_source TEXT);
CREATE TABLE IF NOT EXISTS outcomes(
  pred_id INTEGER PRIMARY KEY, rec_id INTEGER, root_event_id TEXT, market TEXT,
  horizon_min INTEGER, settle_ts INTEGER, eval_status TEXT, tracked_until_ts INTEGER,
  actual_hit5 INTEGER, actual_hit10 INTEGER, actual_hit20 INTEGER, actual_down_first INTEGER,
  actual_mfe_pct REAL, actual_mae_pct REAL, actual_end_ret_pct REAL, actual_t_hit5_min INTEGER,
  err_mfe_pct REAL, err_end_ret_pct REAL, err_t_hit5_min REAL, err_p_up5 REAL, brier5 REAL);
CREATE TABLE IF NOT EXISTS drop_tracking(
  root_event_id TEXT, market TEXT, dropped_ts INTEGER, dropped_kst TEXT,
  track_until_ts INTEGER, eval_status TEXT,
  max_gain_after_drop_pct REAL, min_gain_after_drop_pct REAL,
  hit5_after_drop INTEGER, hit10_after_drop INTEGER, hit20_after_drop INTEGER,
  target_hit_after_drop INTEGER);
CREATE TABLE IF NOT EXISTS retention(
  window TEXT, from_ts INTEGER, to_ts INTEGER, rounds INTEGER, recs INTEGER, preds INTEGER);
CREATE VIEW IF NOT EXISTS v_predictions_display AS
SELECT p.pred_id, p.round_id, p.as_of_kst, p.market, r.root_event_id, r.first_seen_kst,
       r.first_price, p.price, p.horizon_min,
       p.p_up5, p.p_up10, p.p_up20, p.exp_mfe_pct, p.exp_end_ret_pct, p.exp_mae_pct,
       p.p_down_first, p.t_hit_p25_min, p.t_hit_p50_min, p.t_hit_p75_min,
       p.exp_net_end_pct, p.exp_net_tp5sl3_pct, p.conf_score, p.calib_status,
       p.latest_bar_kst, p.bar_receive_kst, p.data_lag_sec, p.receive_at_source,
       r.status, r.cur_gain_pct, r.peak_gain_pct, r.worst_gain_pct, r.target_hit
FROM predictions p JOIN recommendations r ON r.rec_id = p.rec_id
JOIN root_events r2 ON r2.root_event_id = p.root_event_id;
"""


def _conf_from_calib(p, calib):
    """보정표 근거의 신뢰도 점수(0~100). 표본이 적거나 예측-관측 괴리가 크면 낮다."""
    if not calib:
        return 0.0, "no_calib", 0, None, None
    best = None
    for c in calib:
        if c is None:
            continue
        if best is None or abs(c["pred"] - p) < abs(best["pred"] - p):
            best = c
    if best is None:
        return 0.0, "no_calib", 0, None, None
    gap = abs(best["pred"] - best["obs"])
    scale = max(best["pred"], 0.05)
    agree = max(0.0, 1.0 - gap / scale)
    cov = min(1.0, best["n"] / 2000.0)
    score = round(100.0 * agree * (0.4 + 0.6 * cov), 1)
    note = f"VAL bin pred={best['pred']:.3f} obs={best['obs']:.3f} n={best['n']}"
    return score, "RESEARCH_UNCALIBRATED", best["n"], best["pred"], best["obs"]


def stage_ledger(verbose=True):
    t0 = time.monotonic()
    import polars as pl
    R = pl.read_parquet(OUT / "replay_rows.parquet")
    mf = json.loads((MODELS / "model_p65.json").read_text())
    thr = float(mf["groups"]["hit"][f"hit5_{SCORE_H}"]["val_quantiles"][2])
    calibs = {f"hit5_{H}": mf["groups"]["hit"][f"hit5_{H}"]["calib_val"] for H in HORIZONS}
    resid = {H: mf["groups"]["time"][f"t5_{H}"]["resid_q"] for H in HORIZONS}
    meta = json.loads((OUT / "ctx_meta.json").read_text())
    mks = meta["universe"]
    ctx = core.load_ctx(mks)
    cost, cost_sha, cost_mean = core.load_costs()

    R = R.sort(["tick", "market"])
    tick = R["tick"].to_numpy(); mkarr = R["market"].to_numpy()
    score = R[f"hit5_{SCORE_H}"].to_numpy()
    px = R["px"].to_numpy(); fill = R["fill_px"].to_numpy()
    lag = (core.MIN0 + tick * 60) - (core.MIN0 + (R["at_min"].to_numpy() + 1) * 60)
    recv = R["recv"].to_numpy(); src = R["src"].to_numpy(); at_min = R["at_min"].to_numpy()
    cb = R["cost_bps"].to_numpy()
    P = {k: R[k].to_numpy() for k in R.columns if k.startswith(("hit", "d3_", "mfe", "mae", "r", "t5_"))}

    ticks = np.unique(tick)
    starts = np.searchsorted(tick, ticks)
    ends = np.append(starts[1:], len(tick))
    rounds, recs, preds = [], [], []
    root_events = {}
    active = {}            # market -> dict(root_event_id, first_tick, first_px, score, round_id, n_rounds)
    prev_roots = {}        # market -> 마지막 root_event_id
    rid = 0
    for ri, (t0_, t1_) in enumerate(zip(starts, ends)):
        if t1_ - t0_ == 0:
            continue
        sl = slice(t0_, t1_)
        sc = score[sl]
        order = np.argsort(-sc)
        sel = [int(t0_) + int(i) for i in order if sc[i] >= thr][:TOP_K]   # 전역 인덱스
        prev_markets = set(active.keys())
        status_counts = {"NEW": 0, "HOLD": 0, "STRENGTHENED": 0, "WEAKENED": 0, "DROPPED": 0}
        for gi in sel:
            mk = str(mkarr[gi])
            s_ = float(score[gi])
            if mk in active:
                a = active[mk]
                if s_ > a["last_score"] * (1 + STRENGTHEN_BAND):
                    st = "STRENGTHENED"
                elif s_ < a["last_score"] * (1 - STRENGTHEN_BAND):
                    st = "WEAKENED"
                else:
                    st = "HOLD"
                a["last_score"] = s_; a["last_round"] = ri; a["n_rounds"] += 1
                reid = a["root_event_id"]; prevs = a["prev_score_snapshot"]
                a["prev_score_snapshot"] = s_
                first_tick = a["first_tick"]; first_px = a["first_px"]; nrun = a["n_rounds"]
            else:
                st = "NEW"
                reid = f"{mk}@{int(tick[gi])}"
                r_ = {"root_event_id": reid, "market": mk, "first_round_id": ri,
                      "first_tick": int(tick[gi]), "first_px": float(px[gi]),
                      "prev_root_event_id": prev_roots.get(mk), "n_rounds": 1}
                root_events[reid] = r_
                active[mk] = {"root_event_id": reid, "first_tick": int(tick[gi]),
                              "first_px": float(px[gi]), "last_score": s_, "last_round": ri,
                              "n_rounds": 1, "prev_score_snapshot": s_}
                prevs = None; first_tick = int(tick[gi]); first_px = float(px[gi]); nrun = 1
            rid += 1
            recs.append({"rec_id": rid, "round_id": ri, "root_event_id": reid, "market": mk,
                         "status": st, "score": s_, "prev_score": prevs, "price": float(px[gi]),
                         "first_seen_tick": first_tick, "first_price": first_px,
                         "fill_px": float(fill[gi]), "tick": int(tick[gi]),
                         "data_lag_sec": float(lag[gi]), "recv": float(recv[gi]),
                         "src": int(src[gi]), "rounds_in_run": nrun, "cost_bps": float(cb[gi]),
                         "at_min": int(at_min[gi]), "gidx": gi})
            status_counts[st] += 1
            # 회차별 예측값(기간별) 저장
            for H in HORIZONS:
                p5 = float(P[f"hit5_{H}"][gi]); p10 = float(P[f"hit10_{H}"][gi]); p20 = float(P[f"hit20_{H}"][gi])
                pd3 = float(P[f"d3_{H}"][gi])
                conf, cstat, cn, cp, co = _conf_from_calib(p5, calibs[f"hit5_{H}"])
                t50 = float(P[f"t5_{H}"][gi])
                t25 = max(1.0, t50 + resid[H][1]); t75 = max(1.0, t50 + resid[H][3])
                exp_mfe = float(P[f"mfe{H}"][gi]) * 100.0
                exp_mae = float(P[f"mae{H}"][gi]) * 100.0
                exp_r = float(P[f"r{H}"][gi]) * 100.0
                cost_pct = cb[gi] / 100.0
                exp_net_end = exp_r - cost_pct
                exp_net_tp = p5 * 5.0 + pd3 * (-3.0) + max(0.0, 1 - p5 - pd3) * exp_r - cost_pct
                preds.append({"rec_id": rid, "round_id": ri, "root_event_id": reid, "market": mk,
                              "horizon_min": H, "as_of_ts": int(core.MIN0 + tick[gi] * 60),
                              "price": float(px[gi]),
                              "p_up5": p5, "p_up10": p10, "p_up20": p20,
                              "exp_mfe_pct": exp_mfe, "exp_end_ret_pct": exp_r, "exp_mae_pct": exp_mae,
                              "p_down_first": pd3,
                              "t_hit_p25_min": int(round(t25)), "t_hit_p50_min": int(round(t50)),
                              "t_hit_p75_min": int(round(t75)),
                              "exp_net_end_pct": exp_net_end, "exp_net_tp5sl3_pct": exp_net_tp,
                              "conf_score": conf, "calib_status": cstat,
                              "calib_note": f"{cstat} | VAL bin pred={cp} obs={co} n={cn}" if cp is not None else cstat,
                              "latest_bar_ts": int(core.MIN0 + (at_min[gi] + 1) * 60),  # 봉 마감 시각
                              "bar_receive_ts": (float(recv[gi]) if np.isfinite(recv[gi]) else
                                                 float(core.MIN0 + (at_min[gi] + 1) * 60 + DELAY_BASE)),
                              "data_lag_sec": float(lag[gi]),
                              "receive_at_source": "OBSERVED" if src[gi] == 1 else f"ASSUMED_{DELAY_BASE}S"})
        # DROPPED
        dropped = prev_markets - {str(mkarr[g]) for g in sel}
        for mk in sorted(dropped):
            a = active.pop(mk)
            prev_roots[mk] = a["root_event_id"]
            rid += 1
            recs.append({"rec_id": rid, "round_id": ri, "root_event_id": a["root_event_id"], "market": mk,
                         "status": "DROPPED", "score": float(a["last_score"]), "prev_score": a["last_score"],
                         "price": np.nan, "first_seen_tick": a["first_tick"], "first_price": a["first_px"],
                         "fill_px": np.nan, "tick": int(ticks[ri]), "data_lag_sec": np.nan,
                         "recv": np.nan, "src": -1, "rounds_in_run": a["n_rounds"],
                         "cost_bps": cost.get(mk, {}).get("base_bps", cost_mean["trackA_base_bps"]),
                         "at_min": -1, "gidx": -1})
            root_events[a["root_event_id"]]["dropped_ts"] = int(core.MIN0 + ticks[ri] * 60)
            status_counts["DROPPED"] += 1
        rounds.append({"round_id": ri, "as_of_ts": int(core.MIN0 + ticks[ri] * 60),
                       "n_eval": int(t1_ - t0_), "n_recommended": len(sel),
                       "n_new": status_counts["NEW"], "n_hold": status_counts["HOLD"],
                       "n_strengthened": status_counts["STRENGTHENED"],
                       "n_weakened": status_counts["WEAKENED"], "n_dropped": status_counts["DROPPED"],
                       "score_threshold": thr,
                       "receive_observed_share": r4(float((src[sl] == 1).mean()))})
        if verbose and ri % 300 == 0:
            print(json.dumps({"stage": "ledger-rounds", "round": ri, "recs": len(recs),
                              "elapsed_s": round(time.monotonic() - t0, 1)}, ensure_ascii=False), flush=True)
    # 마지막 라운드에서 살아있는 root은 DROPPED 아님(추적 중)
    for mk, a in active.items():
        root_events[a["root_event_id"]]["dropped_ts"] = None
    # ── 종목별 사후 성과(추천 시점 기준, 미래 데이터는 평가에만 사용)
    by_market = {}
    for r_ in recs:
        if r_["status"] != "DROPPED":
            by_market.setdefault(r_["market"], []).append(r_)
    out_rows, drop_rows = [], []
    DATAEND = core.NMIN
    for bi, fp in enumerate(sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet")))):
        import polars as pl2
        df = pl2.read_parquet(fp)
        for sub in df.partition_by("market"):
            mk = sub["market"][0]
            rs = by_market.get(mk)
            roots_here = [x for x in root_events.values() if x["market"] == mk and x.get("dropped_ts")]
            if not rs and not roots_here:
                continue
            A = core.prepare_arrays(sub.sort("ts"))
            if A is None:
                continue
            A["spH"] = core.sparse_table(A["hf"], np.maximum)
            A["spL"] = core.sparse_table(A["lf"], np.minimum)
            A["spN"] = core.sparse_table(-A["lf"], np.maximum)
            has = A["has"]; haspos = np.where(has)[0]; Cf = A["Cf"]; O = A["O"]
            if rs:
                tk = np.array([x["tick"] for x in rs], dtype=np.int64)
                fp0 = np.array([x["fill_px"] for x in rs], dtype=np.float64)
                first_tick = np.array([x["first_seen_tick"] for x in rs], dtype=np.int64)
                fp1 = np.array([x["first_price"] for x in rs], dtype=np.float64)
                j = np.searchsorted(haspos, tk, side="left")
                okj = j < len(haspos)
                e = np.where(okj, haspos[np.minimum(j, len(haspos) - 1)], -1)
                jf = np.searchsorted(haspos, first_tick, side="left")
                ef = np.where(jf < len(haspos), haspos[np.minimum(jf, len(haspos) - 1)], -1)
                # 현재 상승률·추천 후 최고/최저
                okr = (e >= 0) & (ef >= 0)
                win = np.clip(np.where(okr, e - ef, 1) + 1, 1, core.NMIN - 1)
                mxp = np.where(okr, core.range_op(A["spH"], np.maximum(ef, 0), win, np.maximum), np.nan)
                mnp = np.where(okr, core.range_op(A["spL"], np.maximum(ef, 0), win, np.minimum), np.nan)
                for i, r_ in enumerate(rs):
                    cur = (Cf[max(e[i], 0)] / fp1[i] - 1) * 100 if e[i] >= 0 else np.nan
                    peak = (mxp[i] / fp1[i] - 1) * 100 if okr[i] else np.nan
                    worst = (mnp[i] / fp1[i] - 1) * 100 if okr[i] else np.nan
                    r_["cur_gain"] = cur; r_["peak_gain"] = peak; r_["worst_gain"] = worst
                    r_["target_hit"] = int(okr[i] and mxp[i] >= fp1[i] * 1.05)
                for H in HORIZONS:
                    st_ = np.maximum(e, 0)
                    w = np.clip(np.minimum(np.full(len(rs), H), core.NMIN - st_), 1, None)
                    ok = okr & (e + H - 1 <= DATAEND - 1)
                    mx = np.where(okr, core.range_op(A["spH"], st_, w, np.maximum), np.nan)
                    mn = np.where(okr, core.range_op(A["spL"], st_, w, np.minimum), np.nan)
                    endi = np.clip(e + H - 1, 0, core.NMIN - 1)
                    endr = Cf[endi] / fp0 - 1
                    t5 = core.first_touch(A["spH"], st_, w, fp0 * 1.05)
                    t10 = core.first_touch(A["spH"], st_, w, fp0 * 1.10)
                    t20 = core.first_touch(A["spH"], st_, w, fp0 * 1.20)
                    t3 = core.first_touch(A["spN"], st_, w, -(fp0 * 0.97))
                    for i, r_ in enumerate(rs):
                        if not okr[i]:
                            continue
                        a5 = bool(t5[i] >= 0); a10 = bool(t10[i] >= 0); a20 = bool(t20[i] >= 0)
                        a3 = bool(t3[i] >= 0)
                        downfirst = int(a3 and (not a5 or t3[i] < t5[i]))
                        out_rows.append({
                            "rec_id": r_["rec_id"], "root_event_id": r_["root_event_id"], "market": mk,
                            "horizon_min": H, "settle_ts": int(core.MIN0 + (e[i] + H) * 60),
                            "eval_status": ("CONFIRMED_" + ("2H" if H == 120 else "6H" if H == 360 else
                                                            "24H" if H == 1440 else "72H")) if ok[i] else
                                           ("PENDING_" + ("2H" if H == 120 else "6H" if H == 360 else
                                                          "24H" if H == 1440 else "72H")),
                            "tracked_until_ts": int(core.MIN0 + min(e[i] + H, DATAEND) * 60),
                            "actual_hit5": int(a5), "actual_hit10": int(a10), "actual_hit20": int(a20),
                            "actual_down_first": downfirst,
                            "actual_mfe_pct": (mx[i] / fp0[i] - 1) * 100,
                            "actual_mae_pct": (mn[i] / fp0[i] - 1) * 100,
                            "actual_end_ret_pct": endr[i] * 100,
                            "actual_t_hit5_min": int(t5[i]) if a5 else None})
            # DROPPED 이후 72h 추적
            if roots_here:
                for rt in roots_here:
                    fs = rt["first_tick"]; fp1v = rt["first_px"]
                    jj = np.searchsorted(haspos, fs, side="left")
                    if jj >= len(haspos):
                        continue
                    ef0 = haspos[jj]
                    jd = np.searchsorted(haspos, (rt["dropped_ts"] - core.MIN0) // 60, side="left")
                    ed = haspos[np.minimum(jd, len(haspos) - 1)] if jd < len(haspos) else ef0
                    end_t = min(ef0 + TRACK_MAX_MIN, DATAEND - 1)
                    okd = end_t > ed
                    w = np.array([max(1, end_t - ed)], dtype=np.int64)
                    mxa = core.range_op(A["spH"], np.array([ed]), w, np.maximum)[0] if okd else np.nan
                    mna = core.range_op(A["spL"], np.array([ed]), w, np.minimum)[0] if okd else np.nan
                    t5 = core.first_touch(A["spH"], np.array([ed]), w, np.array([fp1v * 1.05]))[0] if okd else -1
                    t10 = core.first_touch(A["spH"], np.array([ed]), w, np.array([fp1v * 1.10]))[0] if okd else -1
                    t20 = core.first_touch(A["spH"], np.array([ed]), w, np.array([fp1v * 1.20]))[0] if okd else -1
                    confirmed = (ef0 + TRACK_MAX_MIN) <= DATAEND - 1
                    drop_rows.append({
                        "root_event_id": rt["root_event_id"], "market": mk,
                        "dropped_ts": rt["dropped_ts"],
                        "track_until_ts": int(core.MIN0 + min(ef0 + TRACK_MAX_MIN, DATAEND - 1) * 60),
                        "eval_status": "CONFIRMED_72H" if confirmed else "PENDING_72H",
                        "max_gain_after_drop_pct": (mxa / fp1v - 1) * 100 if np.isfinite(mxa) else None,
                        "min_gain_after_drop_pct": (mna / fp1v - 1) * 100 if np.isfinite(mna) else None,
                        "hit5_after_drop": int(t5 >= 0), "hit10_after_drop": int(t10 >= 0),
                        "hit20_after_drop": int(t20 >= 0),
                        "target_hit_after_drop": int(t5 >= 0)})
    # ── DB 기록
    if LEDGER.exists():
        LEDGER.unlink()
    con = sqlite3.connect(LEDGER)
    con.executescript(DDL)
    con.executemany("INSERT INTO meta VALUES(?,?)",
                    [("model_version", MODEL_VERSION), ("cost_version", COST_VERSION),
                     ("built_kst", now_kst()), ("score_definition", f"p(hit5_{SCORE_H}m)"),
                     ("score_threshold", f"{thr}"), ("score_threshold_source", "VAL p95"),
                     ("delay_base_s", str(DELAY_BASE)), ("tracking_max_min", str(TRACK_MAX_MIN)),
                     ("replay_start_kst", kst(core.MIN0 + ticks[0] * 60)),
                     ("replay_end_kst", kst(core.MIN0 + ticks[-1] * 60)),
                     ("calib_status_default", "RESEARCH_UNCALIBRATED")])
    con.executemany("INSERT INTO rounds VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    [(x["round_id"], x["as_of_ts"], kst(x["as_of_ts"]), x["n_eval"], x["n_recommended"],
                      x["n_new"], x["n_hold"], x["n_strengthened"], x["n_weakened"], x["n_dropped"],
                      MODEL_VERSION, COST_VERSION, x["score_threshold"], x["receive_observed_share"])
                     for x in rounds])
    from collections import Counter
    cnt = Counter(r_["root_event_id"] for r_ in recs if r_["status"] != "DROPPED")
    lastr = {r_["root_event_id"]: r_["round_id"] for r_ in recs if r_["status"] != "DROPPED"}
    for x in list(root_events.values()):
        x.setdefault("dropped_ts", None)
        x["n_rounds"] = cnt.get(x["root_event_id"], 0)
        x["last_round_id"] = lastr.get(x["root_event_id"])
    con.executemany("INSERT OR REPLACE INTO root_events VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    [(x["root_event_id"], x["market"], x["first_round_id"],
                      int(core.MIN0 + x["first_tick"] * 60), kst(core.MIN0 + x["first_tick"] * 60),
                      x["first_px"], x["n_rounds"], x.get("last_round_id"), x["dropped_ts"],
                      ("DROPPED" if x["dropped_ts"] else "ACTIVE"), None, x.get("prev_root_event_id"),
                      MODEL_VERSION) for x in list(root_events.values())])
    con.executemany("INSERT INTO recommendations VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    [(x["rec_id"], x["round_id"], x["root_event_id"], x["market"], x["status"],
                      x["score"], x["prev_score"], x["price"],
                      x.get("cur_gain"), x.get("peak_gain"), x.get("worst_gain"), x.get("target_hit", 0),
                      x["rounds_in_run"], kst(core.MIN0 + x["first_seen_tick"] * 60), x["first_price"],
                      x["fill_px"], (int(x["data_lag_sec"]) if np.isfinite(x["data_lag_sec"]) else None),
                      (kst(x["recv"]) if np.isfinite(x["recv"]) else None),
                      ("OBSERVED" if x["src"] == 1 else (f"ASSUMED_{DELAY_BASE}S" if x["src"] == 0 else "N/A")))
                     for x in recs])
    con.executemany("INSERT INTO predictions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    [(i + 1, x["rec_id"], x["round_id"], x["root_event_id"], x["market"], x["horizon_min"],
                      kst(x["as_of_ts"]), x["price"], x["p_up5"], x["p_up10"], x["p_up20"],
                      x["exp_mfe_pct"], x["exp_end_ret_pct"], x["exp_mae_pct"], x["p_down_first"],
                      x["t_hit_p25_min"], x["t_hit_p50_min"], x["t_hit_p75_min"],
                      x["exp_net_end_pct"], x["exp_net_tp5sl3_pct"], x["conf_score"],
                      x["calib_status"], x["calib_note"],
                      kst(x["latest_bar_ts"]), kst(x["bar_receive_ts"]), int(x["data_lag_sec"]),
                      x["receive_at_source"]) for i, x in enumerate(preds)])
    # outcomes: pred_id 매칭
    pred_by = {}
    for i, x in enumerate(preds):
        pred_by[(x["rec_id"], x["horizon_min"])] = i + 1
    orows = []
    for x in out_rows:
        pid = pred_by.get((x["rec_id"], x["horizon_min"]))
        if pid is None:
            continue
        pr = preds[pid - 1]
        settle_ok = x["eval_status"].startswith("CONFIRMED")
        err_mfe = (pr["exp_mfe_pct"] - x["actual_mfe_pct"]) if settle_ok else None
        err_end = (pr["exp_end_ret_pct"] - x["actual_end_ret_pct"]) if settle_ok else None
        err_t = ((pr["t_hit_p50_min"] - x["actual_t_hit5_min"])
                 if (settle_ok and x["actual_t_hit5_min"] is not None) else None)
        err_p = (pr["p_up5"] - x["actual_hit5"]) if settle_ok else None
        orows.append((pid, x["rec_id"], x["root_event_id"], x["market"], x["horizon_min"],
                      x["settle_ts"], x["eval_status"], x["tracked_until_ts"],
                      x["actual_hit5"], x["actual_hit10"], x["actual_hit20"], x["actual_down_first"],
                      x["actual_mfe_pct"], x["actual_mae_pct"], x["actual_end_ret_pct"],
                      x["actual_t_hit5_min"], err_mfe, err_end, err_t, err_p,
                      (err_p ** 2 if err_p is not None else None)))
    con.executemany("INSERT INTO outcomes VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", orows)
    con.executemany("INSERT INTO drop_tracking VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    [(x["root_event_id"], x["market"], x["dropped_ts"],
                      kst(x["dropped_ts"]), x["track_until_ts"], x["eval_status"],
                      x["max_gain_after_drop_pct"], x["min_gain_after_drop_pct"],
                      x["hit5_after_drop"], x["hit10_after_drop"], x["hit20_after_drop"],
                      x["target_hit_after_drop"]) for x in drop_rows])
    # 보존 정책: 전 기간 보존, 창별 조회
    last_ts = int(core.MIN0 + ticks[-1] * 60)
    for wname, secs in (("72h", 72 * 3600), ("7d", 7 * 86400), ("30d", 30 * 86400), ("90d", 90 * 86400),
                        ("all", None)):
        frm = 0 if secs is None else last_ts - secs
        r_ = con.execute("SELECT count(*) FROM rounds WHERE as_of_ts>=?", (frm,)).fetchone()[0]
        c_ = con.execute("SELECT count(*) FROM recommendations WHERE rec_id IN "
                         "(SELECT rec_id FROM recommendations r JOIN rounds rd USING(round_id) "
                         "WHERE rd.as_of_ts>=?)", (frm,)).fetchone()[0]
        p_ = con.execute("SELECT count(*) FROM predictions WHERE round_id IN "
                         "(SELECT round_id FROM rounds WHERE as_of_ts>=?)", (frm,)).fetchone()[0]
        con.execute("INSERT INTO retention VALUES(?,?,?,?,?,?)", (wname, frm, last_ts, r_, c_, p_))
    con.commit()
    con.close()
    jsave(OUT / "ledger_build.json", {
        "built_kst": now_kst(), "rounds": len(rounds), "recs": len(recs), "preds": len(preds),
        "outcomes": len(orows), "drop_tracking": len(drop_rows),
        "root_events": len(root_events), "score_threshold": thr,
        "elapsed_s": round(time.monotonic() - t0, 1)})
    print(json.dumps({"stage": "ledger", "rounds": len(rounds), "recs": len(recs),
                      "preds": len(preds), "outcomes": len(orows), "roots": len(root_events),
                      "drops": len(drop_rows), "elapsed_s": round(time.monotonic() - t0, 1)},
                     ensure_ascii=False))


# ══════════════════════════════════════════════════ 전종목 포착률(recall) 계산용
def stage_coverage():
    """재생 구간의 전 종목·전 틱에 대해 기간별 +5% 도달 여부(사후)를 계산.
    추천의 precision(적중률)을 universe 기저율과 비교하고, 사전 포착률(recall)을 구하기 위함."""
    import polars as pl
    t0 = time.monotonic()
    meta = json.loads((OUT / "ctx_meta.json").read_text())
    mks = meta["universe"]
    d0 = core.DAY_LIST.index(REPLAY_START)
    d1 = core.DAY_LIST.index(REPLAY_END)
    ticks = np.arange(d0 * 1440, (d1 + 1) * 1440, TICK_STEP)
    rows = []
    for bi, fp in enumerate(sorted(glob.glob(str(DATA / "bars" / "batch_*.parquet")))):
        df = pl.read_parquet(fp)
        for sub in df.partition_by("market"):
            mk = sub["market"][0]
            A = core.prepare_arrays(sub.sort("ts"))
            if A is None:
                continue
            A["spH"] = core.sparse_table(A["hf"], np.maximum)
            has, O, Cf = A["has"], A["O"], A["Cf"]
            haspos = np.where(has)[0]
            j = np.searchsorted(haspos, ticks, side="left")
            ok = j < len(haspos)
            e = np.where(ok, haspos[np.minimum(j, len(haspos) - 1)], -1)
            P0 = np.where(ok, O[np.maximum(e, 0)], np.nan)
            out = {"market": np.full(len(ticks), mk), "tick": ticks.astype(np.int64),
                   "e": e.astype(np.int64), "P0": P0.astype(np.float32)}
            for H in HORIZONS:
                st_ = np.maximum(e, 0)
                w = np.clip(np.minimum(np.full(len(ticks), H), core.NMIN - st_), 1, None)
                t5 = core.first_touch(A["spH"], st_, w, np.nan_to_num(P0, nan=1e18) * 1.05)
                out[f"hit5_{H}"] = (t5 >= 0).astype(np.int8)
                out[f"t5_{H}"] = t5.astype(np.int32)
            rows.append(pl.DataFrame(out))
        print(json.dumps({"stage": "coverage", "batch": bi,
                          "elapsed_s": round(time.monotonic() - t0, 1)}, ensure_ascii=False), flush=True)
    C = pl.concat(rows, how="diagonal_relaxed")
    C.write_parquet(OUT / "coverage_rows.parquet", compression="zstd")
    print(json.dumps({"stage": "coverage", "rows": int(C.height),
                      "elapsed_s": round(time.monotonic() - t0, 1)}, ensure_ascii=False))


# ══════════════════════════════════════════════════ 요약
def _q(a, ps=(5, 25, 50, 75, 95)):
    a = np.asarray(a, dtype=float)
    a = a[np.isfinite(a)]
    if not len(a):
        return None
    return {f"p{p}": r4(float(np.percentile(a, p))) for p in ps}


def stage_summary():
    import polars as pl
    t0 = time.monotonic()
    con = sqlite3.connect(f"file:{LEDGER}?mode=ro", uri=True)
    q = lambda s, p=(): con.execute(s, p).fetchall()
    S = {"built_kst": now_kst(), "ledger_path": str(LEDGER),
         "model_version": MODEL_VERSION, "cost_version": COST_VERSION,
         "score_definition": f"p(hit5_{SCORE_H}m)", "tracking_max_min": TRACK_MAX_MIN,
         "calib_status_policy": "RESEARCH_UNCALIBRATED (전향 검증 전에는 확정 확률로 표기하지 않음)"}
    S["ledger"] = {
        "rounds": q("SELECT count(*) FROM rounds")[0][0],
        "span": q("SELECT min(as_of_kst), max(as_of_kst) FROM rounds")[0],
        "recs_by_status": dict(q("SELECT status, count(*) FROM recommendations GROUP BY 1")),
        "root_events": q("SELECT count(*) FROM root_events")[0][0],
        "markets_recommended": q("SELECT count(DISTINCT market) FROM root_events")[0][0],
        "predictions": q("SELECT count(*) FROM predictions")[0][0],
        "outcomes": q("SELECT count(*) FROM outcomes")[0][0],
        "drop_tracking": q("SELECT eval_status, count(*) FROM drop_tracking GROUP BY 1"),
        "receive_at_source": dict(q("SELECT receive_at_source, count(*) FROM predictions GROUP BY 1")),
        "calib_status": dict(q("SELECT calib_status, count(*) FROM predictions GROUP BY 1")),
        "retention": q("SELECT window, rounds, recs, preds FROM retention ORDER BY rowid"),
        "root_rounds_hist": dict(q("SELECT n_rounds, count(*) FROM root_events GROUP BY 1 ORDER BY 1")),
    }
    # 기간별 성과·오차
    H = {}
    for hz in HORIZONS:
        rows = q("""SELECT o.eval_status, o.actual_hit5, o.actual_hit10, o.actual_hit20, o.actual_down_first,
                           o.actual_mfe_pct, o.actual_mae_pct, o.actual_end_ret_pct, o.actual_t_hit5_min,
                           o.err_mfe_pct, o.err_end_ret_pct, o.err_t_hit5_min, o.err_p_up5, o.brier5,
                           p.p_up5, p.p_up10, p.p_up20, p.exp_mfe_pct, p.exp_end_ret_pct, p.exp_mae_pct,
                           p.t_hit_p50_min, p.conf_score, r.status
                    FROM outcomes o JOIN predictions p ON p.pred_id=o.pred_id
                    JOIN recommendations r ON r.rec_id=o.rec_id WHERE o.horizon_min=?""", (hz,))
        if not rows:
            H[str(hz)] = {"n": 0}
            continue
        cols = ["eval_status", "h5", "h10", "h20", "down", "mfe", "mae", "endret", "t5",
                "e_mfe", "e_end", "e_t", "e_p", "brier", "p5", "p10", "p20", "x_mfe", "x_end", "x_mae",
                "t50", "conf", "status"]
        d = {c: [] for c in cols}
        for row in rows:
            for c, v in zip(cols, row):
                d[c].append(v if not isinstance(v, str) else v)
        import numpy as np2
        getn = lambda c: np2.array([np2.nan if x is None else float(x) for x in d[c]], dtype=float)
        st = np2.array(d["eval_status"])
        conf_mask = np2.array([s.startswith("CONFIRMED") for s in st])
        a5 = getn("h5"); cm = conf_mask
        endret = getn("endret")
        cost_pct = 0.6325
        # TP5/SL3 정책: +5% 먼저 → +5, -3% 먼저 → -3, 둘 다 아니면 기간말 수익
        h5 = getn("h5"); dn = getn("down")
        # TP/SL 정책: -3%가 +5%보다 먼저면 -3, 아니고 +5% 도달이면 +5, 둘 다 아니면 기간말 수익
        pol = np2.where(dn == 1, -3.0, np2.where(h5 == 1, 5.0, endret))
        H[str(hz)] = {
            "n": len(rows),
            "confirmed": int(conf_mask.sum()), "pending": int((~conf_mask).sum()),
            "rec_hit5_rate": r4(float(a5[cm].mean())) if cm.any() else None,
            "rec_hit10_rate": r4(float(getn("h10")[cm].mean())) if cm.any() else None,
            "rec_hit20_rate": r4(float(getn("h20")[cm].mean())) if cm.any() else None,
            "down_first_rate": r4(float(getn("down")[cm].mean())) if cm.any() else None,
            "tp5_first_rate": r4(float(np2.nanmean(((h5 == 1) & (dn != 1))[cm]))) if cm.any() else None,
            "actual_mfe_pct_q": _q(getn("mfe")[cm]),
            "actual_mae_pct_q": _q(getn("mae")[cm]),
            "actual_end_ret_pct_mean": r4(float(getn("endret")[cm].mean())) if cm.any() else None,
            "net_fixed_hold_pct_mean": r4(float((endret[cm] - cost_pct).mean())) if cm.any() else None,
            "net_tp5sl3_pct_mean": r4(float((pol[cm] - cost_pct).mean())) if cm.any() else None,
            "net_tp5sl3_median": r4(float(np2.median(pol[cm] - cost_pct))) if cm.any() else None,
            "forecast_err_mfe_pct_point_mae": r4(float(np2.nanmean(np2.abs(getn("e_mfe"))))) if cm.any() else None,
            "forecast_err_end_pct_point_mae": r4(float(np2.nanmean(np2.abs(getn("e_end"))))) if cm.any() else None,
            "forecast_err_time_min_mae": r4(float(np2.nanmean(np2.abs(getn("e_t"))))) if cm.any() else None,
            "pred_prob_mean": r4(float(getn("p5")[cm].mean())) if cm.any() else None,
            "brier_mean": r4(float(np2.nanmean(getn("brier")))) if cm.any() else None,
            "t_hit5_min_q": _q(getn("t5")[cm]),
            "conf_score_mean": r4(float(getn("conf")[cm].mean())) if cm.any() else None,
        }
    S["horizons"] = H
    # 보정(확률 vs 실제) — 추천 모집단에서 확률 5분위
    cal = {}
    for hz in HORIZONS:
        rows = q("""SELECT p.p_up5, o.actual_hit5 FROM outcomes o JOIN predictions p ON p.pred_id=o.pred_id
                    WHERE o.horizon_min=? AND o.eval_status LIKE 'CONFIRMED%'""", (hz,))
        if len(rows) < 50:
            cal[str(hz)] = None
            continue
        pp = np.array([r[0] for r in rows]); aa = np.array([r[1] for r in rows], dtype=float)
        qs = np.quantile(pp, [0, .2, .4, .6, .8, 1.0])
        bins = []
        for i in range(5):
            m = (pp >= qs[i]) & ((pp <= qs[i + 1]) if i == 4 else (pp < qs[i + 1]))
            if m.sum() == 0:
                continue
            bins.append({"bin": i, "n": int(m.sum()), "pred": r4(float(pp[m].mean())),
                         "obs": r4(float(aa[m].mean())),
                         "overconf": r4(float(pp[m].mean() - aa[m].mean()))})
        cal[str(hz)] = {"bins": bins, "ece": r4(float(np.mean([abs(b["pred"] - b["obs"]) *
                                                              b["n"] / len(pp) for b in bins])))}
    S["recommendation_calibration"] = cal
    # 전종목 대비 적중률·사전 포착률(RETRO 동일기간 기저율 + 재생 universe)
    try:
        C = pl.read_parquet(OUT / "coverage_rows.parquet")
        R = pl.read_parquet(OUT / "replay_rows.parquet").select(["market", "tick"])
        recs = pl.DataFrame({"market": [x[0] for x in q("SELECT DISTINCT r.market, rd.as_of_ts FROM recommendations r JOIN rounds rd USING(round_id) WHERE r.status!='DROPPED'")],
                             "tick": [int((x[1] - core.MIN0) // 60) for x in q("SELECT DISTINCT r.market, rd.as_of_ts FROM recommendations r JOIN rounds rd USING(round_id) WHERE r.status!='DROPPED'")]})
        cov = {}
        base = C.select(["market", "tick"] + [f"hit5_{h}" for h in HORIZONS])
        j = recs.join(base, on=["market", "tick"], how="left")
        allbase = base.select([f"hit5_{h}" for h in HORIZONS]).to_numpy()
        recbase = j.select([f"hit5_{h}" for h in HORIZONS]).to_numpy()
        for i, h in enumerate(HORIZONS):
            b = float(np.nanmean(allbase[:, i])); rr = float(np.nanmean(recbase[:, i]))
            cov[str(h)] = {"universe_ticks": int(len(allbase)),
                           "universe_hit5_rate": r4(b), "rec_hit5_rate": r4(rr),
                           "lift": r4(rr / b) if b and b > 0 else None}
        # 사전 포착률: +5% 이벤트(틱) 중 직전 30분 안에 추천이 있었던 비율
        recset = set(zip(recs["market"].to_list(), recs["tick"].to_list()))
        rec_by_mk = {}
        for m_, t_ in recset:
            rec_by_mk.setdefault(m_, []).append(t_)
        for m_ in rec_by_mk:
            rec_by_mk[m_] = np.sort(np.array(rec_by_mk[m_]))
        cov_recall = {}
        for h in HORIZONS:
            ev = C.filter(pl.col(f"hit5_{h}") == 1)
            n_ev = ev.height
            mk_l = ev["market"].to_list(); tk_l = ev["tick"].to_list()
            hit = 0
            for m_, t_ in zip(mk_l, tk_l):
                arr = rec_by_mk.get(m_)
                if arr is None or not len(arr):
                    continue
                k = np.searchsorted(arr, t_, side="right")
                if k > 0 and t_ - arr[k - 1] <= 30:
                    hit += 1
            cov_recall[str(h)] = {"events": int(n_ev), "pre_covered_30min": int(hit),
                                  "recall_30min": r4(hit / n_ev) if n_ev else None}
        S["coverage"] = {"rates": cov, "recall": cov_recall,
                         "note": "universe=재생 구간 전 종목·전 틱(체결 가능), recall=이벤트 직전 30분 내 추천 존재 비율"}
    except Exception as e:
        S["coverage"] = {"error": f"{type(e).__name__}: {e}"}
    # 구현 범위 / 미완료
    S["implementation_scope"] = {
        "구현": ["5분 주기 전종목 평가 파이프라인(일반 Python, AI 호출 0)",
                 "다중기간(2h/6h/24h/72h)×3목표(+5/10/20%) 확률·상승폭·도달시간·하락위험·비용후 수익 표시",
                 "SQLite 원장(rounds/root_events/recommendations/predictions/outcomes/drop_tracking/retention)",
                 "연속 추천 root_event_id 연결 + 회차별 예측 별도 저장",
                 "NEW/HOLD/STRENGTHENED/WEAKENED/DROPPED 상태 및 추천 후 현재/최고/최저 상승률·목표도달",
                 "DROPPED·목표도달 후 최초 포착+72h까지 추적(PENDING_72H vs CONFIRMED_72H)",
                 "최근 5일 순차 5분 재생 검증(실측 receive_at 일부 사용)",
                 "RESEARCH_UNCALIBRATED 표기 및 보정표 근거 기록"],
        "미완료": ["5분 상시 예약 실행 미등록(이번 회차는 재생 검증만)",
                   "실시간 수집기 연결·무인 갱신 미구현(재생은 90일 공식 데이터 기반)",
                   "72h 결과가 확정되지 않은 예측의 전향 평가 대기(원장에 PENDING으로 보존)",
                   "30d/90d 보존 창은 스키마·조회만 구현(재생 5일이라 데이터 없음)",
                   "확률 보정은 전향 검증 전이라 RESEARCH_UNCALIBRATED(확정 확률 아님)"],
        "운영 경계": "자동주문 0 · 신규 예약 0 · 운영 DB mode=ro 읽기만 · 기존 수집기/동결전략/예산/모의투자 코드 무수정",
    }
    S["elapsed_s"] = round(time.monotonic() - t0, 1)
    jsave(OUT / "tracker_summary.json", S)
    print(json.dumps({k: S["ledger"][k] for k in ("rounds", "root_events", "predictions", "outcomes")},
                     ensure_ascii=False))
    return S


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["model", "replay", "ledger", "coverage", "summary"])
    ap.add_argument("--group", default="hit", choices=["hit", "d3", "reg", "time"])
    a = ap.parse_args()
    if a.stage == "model":
        stage_model(a.group)
    elif a.stage == "replay":
        stage_replay()
    elif a.stage == "ledger":
        stage_ledger()
    elif a.stage == "coverage":
        stage_coverage()
    elif a.stage == "summary":
        stage_summary()
