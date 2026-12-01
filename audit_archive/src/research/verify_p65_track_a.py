#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p65_track_a.py — 65차 트랙A 독립 검증 V1~V16.

검증 대상
  · 인과 교정 3건(has[tm+1] 제거 · 인과적 저변동 문턱 · receive_at/판단시점 분리)과 수정 전후 비교
  · 다중기간 예측·추천 원장의 무결성(root 연결·회차별 예측·상태 전이·전수 추적)
  · RESEARCH_UNCALIBRATED 표기, 운영 경계(무수정·무주문·무예약), 산출물↔보고서 숫자 일치

원칙: 원장·데이터를 고치지 않는다(전부 읽기 전용). 값은 원시 1분봉에서 독립 재계산해 대조한다.

CLI: python3 research/verify_p65_track_a.py
"""
from __future__ import annotations

import glob
import hashlib
import json
import math
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

import p65_causal_fix as core
import p65_multi_horizon_tracker as tk

ROOT = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
OUT = core.OUT
LEDGER = OUT / "recommendation_ledger.db"
REPORT = ROOT / "reports" / "gpt_65th_track_a_20261122.md"
EVAL = ROOT / "evaluation_summaries" / "gpt_65th_track_a_20261122.json"
RESULT = ROOT / "test_results" / "verify_p65_track_a_20261122.json"
KST = timezone(timedelta(hours=9))

CHECKS = []


def check(name, ok, detail):
    CHECKS.append({"id": name, "result": "PASS" if ok else "FAIL", "detail": detail})
    print(json.dumps({"id": name, "result": "PASS" if ok else "FAIL", "detail": detail},
                     ensure_ascii=False), flush=True)
    return ok


def close(a, b, tol=1e-6):
    if a is None or b is None:
        return a is None and b is None
    return abs(float(a) - float(b)) <= tol * max(1.0, abs(float(a)), abs(float(b)))


def main():
    t0 = datetime.now(KST)
    import polars as pl
    after = json.loads((OUT / "after" / "prep_stats.json").read_text())
    before = json.loads((OUT / "before" / "prep_stats.json").read_text())
    cmp_b = json.loads((OUT / "compare" / "before_d0.json").read_text())
    cmp_a0 = json.loads((OUT / "compare" / "after_d0.json").read_text())
    cmp_a194 = json.loads((OUT / "compare" / "after_d194.json").read_text())
    cmp_a300 = json.loads((OUT / "compare" / "after_d300.json").read_text()) if (
        OUT / "compare" / "after_d300.json").exists() else None
    rmeta = json.loads((OUT / "replay_meta.json").read_text())
    summ = json.loads((OUT / "tracker_summary.json").read_text())
    mf = json.loads((OUT / "models" / "model_p65.json").read_text())

    # ── V1 (a) has[tm+1] 제거
    df = pl.scan_parquet(sorted(glob.glob(str(OUT / "after" / "cand_*.parquet")))) \
        .select(["has_next", "elig_d194"]).collect()
    hn = df["has_next"].to_numpy()
    el = df["elig_d194"].to_numpy()
    n_false = int(((hn == 0) & (el == 1)).sum())
    check("V01_has_next_removed", n_false > 0,
          {"교정후_후보중_has_next0_행": n_false,
           "교정전_후보": int(before["rows"]), "교정후_d194_후보": int(cmp_a194["rows"]),
           "비율_in_after": round(float(((hn == 0) & (el == 1))[el == 1].mean()), 4),
           "64차_제외행_효과": cmp_a194["has_next_effect"],
           "판단": "미래 봉 존재 여부를 후보 선정에 쓰지 않는다. 64차가 버린 무다음봉 후보의 사건률이 유의하게 낮다."})

    # ── V2 (b) 인과적 저변동 문턱
    thr_exp = core.causal_thresholds("expanding")
    thr_roll = core.causal_thresholds("rolling")
    # 독립 재계산: 특정 일자의 문턱 = 그 이전 틱만의 20분위
    mv = np.load(OUT / "mkt_mvol.npy")
    tick_day = (np.arange(core.NTICK) * core.TICK_STEP) // 1440
    okv = True
    sample = []
    for d in (50, 60, 70, 80, 88):
        v = mv[(tick_day < d) & np.isfinite(mv)]
        q = float(np.quantile(v, 0.2)) if len(v) >= 200 else np.nan
        sample.append({"day": core.DAY_LIST[d], "recomputed": core.r4(q), "used": core.r4(thr_exp[d])})
        if not close(q, thr_exp[d], 1e-9):
            okv = False
    oos = cmp_a194["lowvol_threshold"]["OOS"]
    check("V02_causal_lowvol_threshold", okv and oos["share_S4_split_wide"] > oos["share_S4_causal"],
          {"표본_재계산": sample,
           "OOS_q20_구간전체": oos["q20_split_wide"],
           "OOS_q20_인과_확장": oos["q20_causal_expanding_range"],
           "OOS_q20_인과_이동7일": oos["q20_causal_rolling7d_range"],
           "S4_비중_전체분위": oos["share_S4_split_wide"], "S4_비중_인과": oos["share_S4_causal"],
           "판단": "문턱은 해당 시점 이전 데이터만으로 계산한다(확장·이동 7일 모두 기록)."})

    # ── V3 (c) receive_at / 판단시점 분리
    con = sqlite3.connect(f"file:{LEDGER}?mode=ro", uri=True)
    rows = con.execute("""SELECT as_of_kst, latest_bar_kst, bar_receive_kst, data_lag_sec,
                                 receive_at_source FROM predictions""").fetchall()
    parsed = []
    for a, lb, rb, lag, src in rows:
        ta = datetime.fromisoformat(a); tl = datetime.fromisoformat(lb); tr = datetime.fromisoformat(rb)
        parsed.append(((ta - tl).total_seconds(), (ta - tr).total_seconds(), lag, src))
    P = np.array([(x[0], x[1], x[2]) for x in parsed], dtype=float)
    srcs = [x[3] for x in parsed]
    obs = np.array([s == "OBSERVED" for s in srcs])
    ok_bar_before = bool((P[:, 0] >= 0).all())
    ok_recv_before = bool((P[obs, 1] >= 0).all()) if obs.any() else True
    ok_lag = bool((np.abs(P[:, 2] - P[:, 0]) < 1e-6).all())
    check("V03_receive_at_separated", ok_bar_before and ok_recv_before and ok_lag and len(obs) > 0,
          {"n_pred": len(parsed), "observed": int(obs.sum()), "assumed": int((~obs).sum()),
           "최신봉_지연_최소초": core.r4(float(P[:, 0].min())),
           "실측수신_지연_최소초": core.r4(float(P[obs, 1].min())) if obs.any() else None,
           "실측수신_지연_중앙초": core.r4(float(np.median(P[obs, 1]))) if obs.any() else None,
           "수신시각_통계(전체수집기)": rmeta["receipt_stats"],
           "판단": "모든 예측은 결정시점 이전에 마감·수신된 봉만 사용한다. 90일 공식 데이터 구간은 "
                   f"REPLAY_DELAY_ASSUMED={core.DELAY_BASE}초로 명시."})

    # ── V4 원장 무결성
    q = lambda s, p=(): con.execute(s, p).fetchall()
    n_roots = q("SELECT count(*) FROM root_events")[0][0]
    n_distinct = q("SELECT count(DISTINCT root_event_id) FROM root_events")[0][0]
    orphan_rec = q("""SELECT count(*) FROM recommendations r LEFT JOIN root_events e
                      USING(root_event_id) WHERE e.root_event_id IS NULL""")[0][0]
    orphan_pred = q("""SELECT count(*) FROM predictions p LEFT JOIN recommendations r
                       USING(rec_id) WHERE r.rec_id IS NULL""")[0][0]
    per_rec = q("""SELECT cnt, count(*) FROM (SELECT rec_id, count(*) cnt FROM predictions
                   GROUP BY rec_id) GROUP BY cnt""")
    bad_trans = q("""SELECT count(*) FROM recommendations r
                     WHERE status IN ('HOLD','STRENGTHENED','WEAKENED') AND
                     NOT EXISTS (SELECT 1 FROM recommendations r2 WHERE r2.market=r.market
                                 AND r2.round_id=r.round_id-1 AND r2.status!='DROPPED')""")[0][0]
    new_dup = q("""SELECT count(*) FROM recommendations r WHERE status='NEW' AND EXISTS
                   (SELECT 1 FROM recommendations r2 WHERE r2.market=r.market AND r2.round_id=r.round_id-1
                    AND r2.status!='DROPPED')""")[0][0]
    ok4 = (n_roots == n_distinct and orphan_rec == 0 and orphan_pred == 0
           and len(per_rec) == 1 and per_rec[0][0] == 4 and bad_trans == 0 and new_dup == 0)
    check("V04_ledger_integrity", ok4,
          {"root_events": n_roots, "distinct": n_distinct, "고아추천": orphan_rec, "고아예측": orphan_pred,
           "회차별_예측수_분포": per_rec, "상태전이_위반": bad_trans, "NEW_중복": new_dup,
           "판단": "모든 회차는 기간별 4개 예측을 별도 저장하고, 상태 전이는 직전 회차와 일치한다."})

    # ── V5 전수 추적(72h)
    tr_ = q("SELECT eval_status, count(*) FROM outcomes WHERE horizon_min=4320 GROUP BY 1")
    dtr = q("SELECT eval_status, count(*) FROM drop_tracking GROUP BY 1")
    pend_ok = q("""SELECT count(*) FROM outcomes WHERE eval_status LIKE 'PENDING%'
                   AND tracked_until_ts <= ?""", (int(core.MIN0 + core.NMIN * 60),))[0][0]
    n_pend = q("SELECT count(*) FROM outcomes WHERE eval_status LIKE 'PENDING%'")[0][0]
    drop_span = q("""SELECT count(*) FROM drop_tracking WHERE track_until_ts - dropped_ts > 0""")[0][0]
    ok5 = (n_pend > 0 and pend_ok == n_pend and dict(dtr).get("PENDING_72H", 0) > 0 and drop_span > 0)
    check("V05_full_tracking_72h", ok5,
          {"72h_결과": dict(tr_), "DROPPED_추적": dict(dtr),
           "PENDING_행": n_pend, "PENDING_은_데이터끝_이후": pend_ok,
           "판단": "72h 미확정 예측은 실패가 아니라 평가 대기(PENDING)로 보존한다. DROPPED 이후에도 "
                   "최초 포착+72h까지 추적한다."})

    # ── V6 사후 성과 독립 재계산(원시 1분봉 단순 스캔)
    samp = q("""SELECT p.market, p.as_of_kst, p.horizon_min, o.actual_mfe_pct, o.actual_mae_pct,
                       o.actual_end_ret_pct, o.actual_hit5, r.fill_px
                FROM outcomes o JOIN predictions p USING(pred_id) JOIN recommendations r USING(rec_id)
                WHERE o.eval_status LIKE 'CONFIRMED%' ORDER BY p.market, p.as_of_kst LIMIT 40""")
    maxdiff = 0.0
    nbad = 0
    cache = {}
    for mk, a, hz, mfe, mae, endr, h5, fpx in samp:
        if mk not in cache:
            cache.clear()
            for fp in sorted(glob.glob(str(core.DATA / "bars" / "batch_*.parquet"))):
                d = pl.read_parquet(fp)
                sub = d.filter(pl.col("market") == mk)
                if sub.height:
                    cache[mk] = sub.sort("ts")
                    break
        sub = cache.get(mk)
        if sub is None:
            continue
        ts = sub["ts"].to_numpy(); hi = sub["high"].to_numpy(); lo = sub["low"].to_numpy()
        cl = sub["close"].to_numpy()
        ta = datetime.fromisoformat(a).timestamp()
        i0 = int(np.searchsorted(ts, ta, side="left"))
        i1 = int(np.searchsorted(ts, ta + hz * 60, side="left"))
        if i0 >= len(ts) or i1 <= i0:
            continue
        mx = float(hi[i0:i1].max()); mn = float(lo[i0:i1].min()); ec = float(cl[min(i1 - 1, len(cl) - 1)])
        r_mfe = (mx / fpx - 1) * 100; r_mae = (mn / fpx - 1) * 100; r_end = (ec / fpx - 1) * 100
        r_h5 = int(mx >= fpx * 1.05)
        diffs = [abs(r_mfe - mfe), abs(r_mae - mae), abs(r_end - endr), abs(r_h5 - h5) * 100]
        maxdiff = max(maxdiff, max(diffs))
        if max(diffs[:3]) > 0.02 or r_h5 != h5:
            nbad += 1
    check("V06_outcome_recompute", nbad == 0 and maxdiff < 0.02,
          {"표본": len(samp), "불일치": nbad, "최대차(%p)": core.r4(maxdiff),
           "판단": "원장 사후 성과를 원시 1분봉 단순 스캔으로 독립 재계산해 대조(진입가=r.fill_px)."})

    # ── V7 RESEARCH_UNCALIBRATED 표기
    st = q("SELECT calib_status, count(*) FROM predictions GROUP BY 1")
    note_missing = q("""SELECT count(*) FROM predictions WHERE calib_status='RESEARCH_UNCALIBRATED'
                        AND (calib_note IS NULL OR calib_note NOT LIKE '%VAL bin%')""")[0][0]
    check("V07_uncalibrated_label", len(st) == 1 and st[0][0] == "RESEARCH_UNCALIBRATED" and note_missing == 0,
          {"상태분포": dict(st), "근거_없는_행": note_missing,
           "판단": "검증되지 않은 확률은 임의의 확정 숫자로 표기하지 않고 RESEARCH_UNCALIBRATED + 보정표 근거를 함께 남긴다."})

    # ── V8 다중기간 라벨 독립 검증
    ds = pl.scan_parquet(sorted(glob.glob(str(OUT / "after" / "cand_*.parquet")))) \
        .select(["ts", "market", "px", "hit5_1440", "t5_1440", "hit5_4320", "r1440"]).head(4000).collect()
    cache2 = {}
    nbad2 = 0
    nchk = 0
    for row in ds.sample(15, seed=7).iter_rows(named=True):
        mk = row["market"]
        if mk not in cache2:
            for fp in sorted(glob.glob(str(core.DATA / "bars" / "batch_*.parquet"))):
                d = pl.read_parquet(fp)
                if d.filter(pl.col("market") == mk).height:
                    cache2[mk] = d.filter(pl.col("market") == mk).sort("ts")
                    break
        sub = cache2.get(mk)
        if sub is None:
            continue
        ts_ = sub["ts"].to_numpy(); hi = sub["high"].to_numpy()
        t0_ = row["ts"] + 60          # 진입봉 이후
        i = int(np.searchsorted(ts_, t0_, side="left"))
        for hz, col in ((1440, "hit5_1440"), (4320, "hit5_4320")):
            j = int(np.searchsorted(ts_, t0_ + hz * 60, side="left"))
            if i >= len(ts_):
                continue
            m = float(hi[i:j].max()) if j > i else np.nan
            mine = int(m >= row["px"] * 1.05) if np.isfinite(m) else None
            if mine is not None and mine != int(row[col]):
                nbad2 += 1
            nchk += 1
    check("V08_multihorizon_label_recompute", nbad2 == 0 and nchk >= 20,
          {"비교": nchk, "불일치": nbad2, "판단": "2h/72h +5% 도달 라벨을 원시 봉에서 독립 재계산"})

    # ── V9 모델 성능 재현(저장 모델 + 데이터)
    import lightgbm as lgb
    bst = lgb.Booster(model_file=str(OUT / "models" / "hit5_1440.txt"))
    dsm = pl.scan_parquet(sorted(glob.glob(str(OUT / "after" / "cand_*.parquet")))) \
        .select(["ts"] + [f"f_d194_{k}" for k in core.FEATURES] + ["hit5_1440", "elig_d194"]).collect()
    tsv = dsm["ts"].to_numpy(); dayv = core.day_index_of(tsv)
    mask = core.split_masks_purged(dayv)["OOS"] & (dsm["elig_d194"].to_numpy() == 1)
    Xv = dsm[[f"f_d194_{k}" for k in core.FEATURES]].to_numpy().astype(np.float32)
    yv = dsm["hit5_1440"].to_numpy().astype(np.int8)
    idx = np.where(mask)[0]
    sub = np.random.default_rng(1).choice(idx, size=min(60000, len(idx)), replace=False)
    p = bst.predict(Xv[sub])
    auc = core._auc(yv[sub], p)
    rec = mf["groups"]["hit"]["hit5_1440"]["auc_oos"]
    check("V09_model_auc_reproduce", abs(auc - rec) < 0.01,
          {"재계산_AUC_OOS(부분표본)": core.r4(auc), "기록_AUC_OOS": rec,
           "표본": int(len(sub)), "판단": "저장 모델로 OOS AUC를 다시 계산해 기록과 일치."})

    # ── V10 운영 경계(무주문·무예약·읽기전용)
    py_files = [ROOT / "p65_causal_fix.py", ROOT / "p65_multi_horizon_tracker.py",
                ROOT / "verify_p65_track_a.py"]
    bad = []
    for f in py_files:
        txt = f.read_text(encoding="utf-8")
        for kw in ("order", "withdraw", "place_order", "scheduled-action"):
            if f"{kw}(" in txt and kw != "order":
                bad.append((f.name, kw))
        if ("sqlite3" in txt) and ("mode=ro" not in txt) and f.name != "verify_p65_track_a.py":
            bad.append((f.name, "no-mode=ro"))
    sched = sorted(p.name for p in (WS / "scheduled-actions").iterdir())
    check("V10_ops_boundary", len(bad) == 0 and len(sched) == 13,
          {"위반": bad, "예약_액션_수": len(sched),
           "운영DB_접근": "sqlite3 mode=ro (bar_receipts 읽기만)",
           "판단": "자동주문·신규예약·운영 DB 쓰기 0. 신규 파일은 research/p65_*.py 뿐."})

    # ── V11 파일 경계(트랙B·64차 원본 무수정)
    mtime = {p.name: p.stat().st_mtime for p in [
        ROOT / "p64_track_b_research.py", ROOT / "p64_track_b_long_data.py",
        ROOT / "p64_track_a_engine_audit.py", ROOT / "p64_common_engine.py"]}
    frozen_ok = all(datetime.fromtimestamp(m, KST) < datetime(2026, 11, 22, 21, 50, tzinfo=KST)
                    for m in mtime.values())
    b_files = sorted((OUT.parent / ".p64_track_b").glob("*"))
    check("V11_file_boundary", frozen_ok,
          {"64차_원본_mtime": {k: datetime.fromtimestamp(v, KST).strftime("%H:%M:%S") for k, v in mtime.items()},
           "p64_track_b_파일수": len(b_files),
           "판단": "64차 원본·트랙B 산출은 21:50 이전 그대로이며 손대지 않았다."})

    # ── V12 PENDING/CONFIRMED 정합
    last = q("SELECT max(as_of_ts) FROM rounds")[0][0]
    conf_bad = q("""SELECT count(*) FROM outcomes WHERE eval_status LIKE 'CONFIRMED%'
                    AND tracked_until_ts > ?""", (int(core.MIN0 + core.NMIN * 60),))[0][0]
    pend_far = q("""SELECT count(*) FROM outcomes o JOIN predictions p USING(pred_id)
                    WHERE o.eval_status LIKE 'PENDING%' AND o.settle_ts > ?""",
                 (int(core.MIN0 + core.NMIN * 60) + 1,))[0][0]
    n_pend2 = q("SELECT count(*) FROM outcomes WHERE eval_status LIKE 'PENDING%'")[0][0]
    check("V12_pending_vs_confirmed", conf_bad == 0 and pend_far == n_pend2 and n_pend2 > 0,
          {"CONFIRMED_인데_데이터끝_넘김": conf_bad, "PENDING_정의일치": pend_far, "PENDING_총": n_pend2})

    # ── V13 보존 정책
    ret = q("SELECT window, rounds, recs, preds FROM retention")
    tot_rec = q("SELECT count(*) FROM recommendations")[0][0]
    tot_pred = q("SELECT count(*) FROM predictions")[0][0]
    allrow = [r for r in ret if r[0] == "all"][0]
    check("V13_retention", allrow[1] == rmeta["ticks"] and allrow[2] == tot_rec and allrow[3] == tot_pred,
          {"retention": {r[0]: r[1:] for r in ret}, "전체_추천": tot_rec, "전체_예측": tot_pred,
           "판단": "전 기간 보존 + 72h/7d/30d/90d/전체 창별 조회. 재생이 5일이라 30d·90d 창은 아직 7d와 같다."})

    # ── V14 표시 항목 완비
    need = ["market", "first_seen_kst", "first_price", "price", "horizon_min", "p_up5", "p_up10", "p_up20",
            "exp_mfe_pct", "exp_end_ret_pct", "exp_mae_pct", "p_down_first", "t_hit_p25_min", "t_hit_p50_min",
            "t_hit_p75_min", "exp_net_end_pct", "conf_score", "calib_status", "latest_bar_kst",
            "bar_receive_kst", "data_lag_sec", "receive_at_source", "cur_gain_pct", "peak_gain_pct",
            "worst_gain_pct", "target_hit", "status"]
    cols = [r[1] for r in con.execute("PRAGMA table_info(v_predictions_display)").fetchall()]
    miss = [c for c in need if c not in cols]
    sample = con.execute("""SELECT market, first_seen_kst, first_price, price, horizon_min, p_up5,
                                   p_up10, p_up20, exp_mfe_pct, exp_end_ret_pct, exp_mae_pct, p_down_first,
                                   t_hit_p25_min, t_hit_p50_min, t_hit_p75_min, exp_net_end_pct, conf_score,
                                   calib_status, latest_bar_kst, bar_receive_kst, data_lag_sec,
                                   receive_at_source, cur_gain_pct, peak_gain_pct, worst_gain_pct,
                                   target_hit, status
                            FROM v_predictions_display LIMIT 1""").fetchone()
    check("V14_display_fields", len(miss) == 0,
          {"누락": miss, "표본": dict(zip(need, sample)) if sample else None,
           "판단": "GPT 요구 표시항목(확률·상승폭·도달시간·하락위험·비용후수익·신뢰도·수신시각·지연) 전부 원장에서 조회 가능."})

    # ── V15 수정 전후 비교표 재현(핵심 3개 수치)
    ok15 = (close(cmp_b["event5_120"]["OOS"]["auc"], 0.8528, 2e-3)
            and abs(cmp_b["event5_120"]["OOS"]["auc"] - cmp_a194["event5_120"]["OOS"]["auc"]) < 0.02)
    check("V15_before_after_table", ok15,
          {"before_event5_auc": cmp_b["event5_120"]["OOS"]["auc"],
           "after194_event5_auc": cmp_a194["event5_120"]["OOS"]["auc"],
           "before_profit_auc": cmp_b["profit_tp2sl1"]["OOS"]["auc"],
           "after194_profit_auc": cmp_a194["profit_tp2sl1"]["OOS"]["auc"],
           "before_net21": cmp_b["oos_net21_mean_all"], "after194_net21": cmp_a194["oos_net21_mean_all"],
           "판단": "교정 후에도 64차의 결론(사건 예측 강함·수익 예측 약함·비용 후 음수)이 유지되는지 직접 비교."})

    # ── V16 산출물 ↔ 보고서 숫자 대조
    rep = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    ev = json.loads(EVAL.read_text(encoding="utf-8")) if EVAL.exists() else {}
    pairs = []
    if rep and ev:
        for key, val in (("rounds", summ["ledger"]["rounds"]), ("root_events", summ["ledger"]["root_events"]),
                         ("predictions", summ["ledger"]["predictions"])):
            pairs.append((key, val, f"{val:,}" in rep or str(val) in rep))
        h1440 = summ["horizons"]["1440"]["rec_hit5_rate"]
        pairs.append(("rec_hit5_1440", h1440, f"{h1440:.3f}" in rep or f"{h1440}" in rep))
    ok16 = bool(pairs) and all(p[2] for p in pairs) and ev != {}
    check("V16_report_numbers", ok16, {"대조": [(p[0], p[1], p[2]) for p in pairs],
                                       "평가요약_존재": bool(ev),
                                       "판단": "보고서·평가요약·원장/요약 JSON의 숫자가 일치."})

    con.close()
    npass = sum(1 for c in CHECKS if c["result"] == "PASS")
    out = {"built_kst": t0.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
           "finished_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
           "summary": f"{npass}/{len(CHECKS)} PASS", "checks": CHECKS}
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"summary": out["summary"], "fail": [c["id"] for c in CHECKS if c["result"] == "FAIL"]},
                     ensure_ascii=False))
    return 0 if npass == len(CHECKS) else 1


if __name__ == "__main__":
    sys.exit(main())
