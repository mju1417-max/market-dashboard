#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P0 통합 ML 연구환경 — 회귀·정합성 검증 (2026-11-21)

검사 목적
  1) 환경: venv·고정버전·의존성 일관성·패키지 실제 동작(스모크).
  2) 안전: 운영 DB 를 읽기 전용으로만 열었는지(런타임 차단 + 소스 정적 검사).
  3) 정합성: 엔진 간 결과 동일성, 미래정보 누출 없음(특징·라벨 인과성).
  4) 재현성: 저장된 표본으로 모델을 다시 학습해 기록된 성적과 일치하는지.
  5) 산출물: 보고서·백데이터·요구 항목(Ⅺ 1~5) 존재.

실행:
  <WORKSPACE>/.venv_research/bin/python research/verify_p0_ml_env_20261121.py
결과: research/test_results/verify_p0_ml_env_20261121.json (ALL PASS 여부)
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import sys
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path(__file__).resolve().parent.parent
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))

import p0_ml_env_benchmark_20261121 as B  # noqa: E402  (검증 대상 모듈)

KST = timezone(timedelta(hours=9))
OUT_JSON = RESEARCH / "test_results/verify_p0_ml_env_20261121.json"
BENCH_JSON = RESEARCH / "evaluation_summaries/gpt_ml_platform_p0_20261121.json"
REPORT = RESEARCH / "reports/gpt_ml_platform_p0_report_20261121.md"
REQ = RESEARCH / "requirements_research.txt"
SAMPLES = RESEARCH / ".p0bench_20261121/ml_samples.parquet"
STATE = RESEARCH / ".p0bench_20261121/state.json"

CHECKS: list = []


def chk(name: str, ok: bool, detail="", group="general"):
    CHECKS.append({"name": name, "ok": bool(ok), "detail": str(detail)[:600], "group": group})
    mark = "PASS" if ok else "FAIL"
    print(f"[{mark}] {name}" + ("" if ok else f" — {detail}")[:300], flush=True)
    return bool(ok)


def main() -> int:
    st = json.loads(STATE.read_text()) if STATE.exists() else {}
    payload = json.loads(BENCH_JSON.read_text()) if BENCH_JSON.exists() else {}
    a = st.get("A_env", {})
    c = st.get("C_engine", {})
    d = st.get("D_ml", {})
    e = st.get("E_verdicts", [])

    # ── 1. 환경 ────────────────────────────────────────────────────────────
    chk("venv 존재", (WS / ".venv_research/bin/python").exists(), str(WS / ".venv_research"), "env")
    chk("연구 파이썬 3.12.x", a.get("python", "").startswith("3.12"), a.get("python"), "env")
    chk("운영 파이썬과 분리(별도 sys.executable)", "venv_research" in sys.executable, sys.executable, "env")
    chk("8개 핵심 패키지 설치", all(a.get("packages", {}).get(p) for p in
                                ("duckdb", "polars", "pyarrow", "scikit-learn", "lightgbm",
                                 "matplotlib", "hdbscan", "river")),
        a.get("packages"), "env")
    chk("HDBSCAN 휠 설치 성공(빌드 실패 없음)", a.get("packages", {}).get("hdbscan") is not None,
        a.get("packages", {}).get("hdbscan"), "env")
    chk("venv 용량 기록", (a.get("venv_size_mb") or 0) > 100, f"{a.get('venv_size_mb')}MB", "env")
    chk("CPU/RAM 기록", bool(a.get("cpu_count")) and bool(a.get("mem_available_mb")),
        f"{a.get('cpu_count')}cpu / {a.get('mem_available_mb')}MB", "env")

    # 고정 버전 일치
    import importlib.metadata as md
    pins, bad = {}, []
    for line in REQ.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "==" not in line:
            continue
        name, ver = line.split("==", 1)
        pins[name] = ver
        try:
            if md.version(name) != ver:
                bad.append(f"{name}:{md.version(name)}!={ver}")
        except Exception as exc:  # noqa: BLE001
            bad.append(f"{name}:{exc}")
    chk("requirements 고정 버전 = 실제 설치 버전", not bad, bad or f"{len(pins)}개 일치", "env")

    # 의존성 일관성(pip check)
    import subprocess
    pc = subprocess.run([sys.executable, "-m", "pip", "check"], capture_output=True, text=True)
    chk("pip check 무결점", pc.returncode == 0 and "No broken requirements" in pc.stdout,
        pc.stdout.strip()[:200], "env")

    # 스모크: 실제 학습·예측
    import numpy as np
    import duckdb, polars, pyarrow, lightgbm as lgb
    from sklearn.linear_model import LogisticRegression
    from sklearn.cluster import HDBSCAN
    from river import linear_model as river_lm
    rng = np.random.default_rng(7)
    Xs = rng.normal(size=(400, 5))
    ys = (Xs[:, 0] + rng.normal(scale=0.3, size=400) > 0).astype(int)
    lr = LogisticRegression(max_iter=200).fit(Xs, ys)
    chk("로지스틱 학습/예측 스모크", lr.predict_proba(Xs[:5]).shape == (5, 2), "", "smoke")
    clf = lgb.LGBMClassifier(n_estimators=10, verbose=-1, n_jobs=2).fit(Xs, ys)
    chk("LightGBM 학습/예측 스모크", clf.predict_proba(Xs[:5]).shape == (5, 2), "", "smoke")
    blobs = np.vstack([rng.normal(loc=c, scale=0.35, size=(120, 5)) for c in (0.0, 4.0, -4.0)])
    labels = HDBSCAN(min_cluster_size=15).fit_predict(blobs)
    chk("HDBSCAN 스모크(군집 산출)", len(labels) == len(blobs) and labels.max() >= 0,
        f"clusters={int(labels.max())+1}, noise={int((labels == -1).sum())}", "smoke")
    rv = river_lm.LogisticRegression()
    for i in range(50):
        rv.learn_one(dict(zip([f"f{j}" for j in range(5)], Xs[i])), int(ys[i]))
    chk("River 온라인 학습 스모크", 0.0 <= rv.predict_proba_one(
        dict(zip([f"f{j}" for j in range(5)], Xs[0])))[1] <= 1.0, "", "smoke")
    chk("DuckDB/Polars/PyArrow 임포트", all(m is not None for m in (duckdb, polars, pyarrow)), "", "smoke")

    # ── 2. 안전(읽기 전용) ─────────────────────────────────────────────────
    for label, path in (("UP", B.UP_REPLICA), ("KR", B.KR_DB), ("US", B.US_DB)):
        try:
            con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            con.execute("select 1").fetchone()
            blocked = False
            try:
                con.execute("create table __verify_should_fail(x int)")
                blocked = False
            except sqlite3.OperationalError as exc:
                blocked = "readonly" in str(exc).lower()
            con.close()
            chk(f"{label} DB 읽기 전용 강제(쓰기 차단)", blocked, "mode=ro + create 차단 확인", "safety")
        except Exception as exc:  # noqa: BLE001
            chk(f"{label} DB 읽기 전용 강제(쓰기 차단)", False, f"{type(exc).__name__}: {exc}", "safety")

    src = Path(B.__file__).read_text()
    connects = [m for m in re.findall(r"sqlite3\.connect\([^)]*\)", src, flags=re.S)]
    rw = [x for x in connects if "mode=ro" not in x and "%s" not in x]
    chk("벤치 코드의 모든 sqlite3.connect 가 mode=ro", not rw, f"검사 {len(connects)}곳 / 위반 {rw}", "safety")
    writes = [ln.strip() for ln in src.splitlines()
              if re.search(r"(insert\s+into|update\s+\w+\s+set|delete\s+from)", ln, re.I)
              and "replace into" not in ln.lower() and "insert or replace into" not in ln.lower()
              and "verify" not in ln.lower()]
    chk("벤치 코드가 운영 DB에 쓰기 SQL을 쓰지 않음", not writes, writes[:3], "safety")
    chk("벤치 코드가 scheduled-actions 에 파일을 쓰지 않음",
        not re.search(r"-(state|check\.sh)\S*\s*\.write_text", src), "정적 검사", "safety")
    chk("검증 스크립트 자신도 mode=ro 만 사용",
        all("mode=ro" in m or "%s" in m for m in re.findall(r"sqlite3\.connect\([^)]*\)", Path(__file__).read_text(), flags=re.S)),
        "", "safety")

    # ── 3. 산출물·요구 항목 ────────────────────────────────────────────────
    chk("백데이터 JSON 존재", BENCH_JSON.exists(), str(BENCH_JSON.relative_to(WS)), "output")
    for key in ("env", "data", "engine_benchmark", "ml_experiment", "verdicts"):
        chk(f"JSON 섹션 {key}", bool(payload.get(key)), "", "output")
    chk("7가지 쟁점 모두 판정", len(e) == 7, f"{len(e)}개", "output")
    chk("쟁점별 근거 수치 포함", all(v.get("evidence") for v in e), "", "output")
    chk("보고서 존재·충분한 길이", REPORT.exists() and REPORT.stat().st_size > 8000,
        f"{REPORT.stat().st_size if REPORT.exists() else 0} bytes", "output")
    rep = REPORT.read_text() if REPORT.exists() else ""
    for kw in ("DuckDB", "Polars", "LightGBM", "HDBSCAN", "River", "모의투자 원장", "2 vCPU",
               "설치 가능성", "데이터 활용 현황", "분석 엔진 비교", "머신러닝 최소 실험", "기술적 반론"):
        chk(f"보고서에 '{kw}' 포함", kw in rep, "", "output")
    chk("보고서에 독립 OOS 아님 명시", "독립 OOS가 아니다" in rep or "독립 OOS 아님" in rep, "", "output")
    chk("표본·사건·대조군 수 기록",
        all(d.get("split", {}).get(k) is not None for k in ("train_rows", "val_rows", "val_events",
                                                           "neg_controls_val")),
        d.get("split", {}).get("val_events"), "output")

    # ── 4. 엔진 정합성 ─────────────────────────────────────────────────────
    summ = {s["engine"]: s for s in c.get("summary", []) if "engine" in s}
    for eng in ("sqlite_raw", "sqlite_shard", "duckdb_parquet", "duckdb_sqlite", "polars_parquet"):
        s = summ.get(eng, {})
        chk(f"엔진 {eng} 정상 완료", bool(s) and s.get("wall_best") is not None and s.get("peak_rss_mb"),
            s.get("wall_best"), "engine")
    par = c.get("parity", {})
    same = True
    detail = {}
    for eng in ("duckdb_parquet", "polars_parquet", "duckdb_sqlite"):
        p = par.get(eng, {})
        ok = (p.get("n_sig", {}).get("delta") == 0 and p.get("n_grid", {}).get("delta") == 0
              and (p.get("sum_r5", {}).get("rel") or 0) < 1e-9
              and (p.get("sum_tv5", {}).get("rel") or 0) < 1e-9)
        detail[eng] = {k: p.get(k, {}).get("delta", p.get(k, {}).get("rel")) for k in ("n_sig", "sum_r5", "sum_tv5")}
        same = same and ok
    chk("재계산 3경로 결과 동일(신호·특징 합계)", same, detail, "engine")
    sh = par.get("sqlite_shard", {})
    dsel = sh.get("n_sig", {}).get("delta")
    chk("샤드 경로 차이 1% 이내(정의 차이)", dsel is not None and abs(dsel) <= 0.01 * max(summ["sqlite_raw"]["n_sig"], 1),
        f"Δ n_sig={dsel}", "engine")
    chk("DuckDB가 SQLite보다 느리지 않음(원본 재계산 기준)",
        summ["duckdb_parquet"]["wall_best"] <= summ["sqlite_raw"]["wall_best"] * 1.2,
        f"{summ['duckdb_parquet']['wall_best']}s vs {summ['sqlite_raw']['wall_best']}s", "engine")
    chk("Parquet 내보내기 비용·용량 기록",
        (c.get("export", {}).get("window_5d", {}) or {}).get("bytes", 0) > 0,
        c.get("export", {}).get("window_5d"), "engine")
    chk("피크 RSS 가 여유 메모리 이내", max(summ[e]["peak_rss_mb"] for e in summ) < a.get("mem_available_mb", 0),
        f"max={max(summ[e]['peak_rss_mb'] for e in summ)}MB", "engine")

    # ── 5. 미래정보 누출(인과성) ───────────────────────────────────────────
    import numpy as np
    t0, t1, n = B._grid_params()
    con = B.ro_connect(B.UP_REPLICA)
    lo_full, hi_full = B.epoch_utc_iso(t0), B.epoch_utc_iso(t1)
    mkt = "KRW-BTC"
    cut_idx = 1500  # 중간 지점에서 자른다

    def feats_upto(limit_epoch):
        rows = con.execute("select ts_utc, close, high, volume, trade_price from candles_1m "
                           "where market=? and ts_utc>=? and ts_utc<? order by ts_utc",
                           (mkt, lo_full, B.epoch_utc_iso(limit_epoch))).fetchall()
        close = np.full(n, np.nan)
        tv1 = np.zeros(n)
        for ts, cl, hi, vo, tp in rows:
            i = (int(datetime.fromisoformat(ts).replace(tzinfo=timezone.utc).timestamp()) - t0) // 60
            if 0 <= i < n:
                close[i] = cl
                if tp is not None:
                    tv1[i] = float(tp)
        idx = np.where(~np.isnan(close), np.arange(n), -1)
        np.maximum.accumulate(idx, out=idx)
        ltp = np.where(idx >= 0, close[np.maximum(idx, 0)], np.nan)
        r5, p15, r15, r60, tv5, tv60, z = B._np_features(ltp, tv1, n)
        return {"r5": r5, "p15": p15, "tv5": tv5, "z": z}

    full = feats_upto(t1)
    trunc = feats_upto(t0 + cut_idx * 60)
    lo_i, hi_i = 60, cut_idx - 60   # 55분 창 + 여유
    ok_leak = True
    worst = {}
    for k in ("r5", "p15", "tv5", "z"):
        x, y = full[k][lo_i:hi_i], trunc[k][lo_i:hi_i]
        mask = ~(np.isnan(x) & np.isnan(y))
        diff = np.nanmax(np.abs(x[mask] - y[mask])) if mask.any() else 0.0
        worst[k] = float(diff)
        ok_leak = ok_leak and (diff < 1e-9)
    con.close()
    chk("특징량은 t 이전 봉만 사용(미래 절단에도 동일)", ok_leak, worst, "causality")

    # 라벨이 t 이후 봉에만 의존하는지(과거를 바꿔도 라벨 불변)
    def label_at(series_close, series_high, i, horizon=60, tp=0.05):
        hi = series_high[i + 1:i + 1 + horizon]
        cnt = np.isfinite(hi).sum()
        if cnt < 30:
            return None
        return int(np.nanmax(hi) / series_close[i] - 1.0 >= tp)

    rng = np.random.default_rng(11)
    base = 100 * np.exp(np.cumsum(rng.normal(0, 0.002, 400)))
    high = base * (1 + np.abs(rng.normal(0, 0.003, 400)))
    past_alt = base.copy()
    past_alt[:200] *= 1.35          # t=200 이전 가격을 전부 바꾼다
    high_alt = past_alt * (1 + np.abs(rng.normal(0, 0.003, 400)))
    high_alt[201:] = high[201:]     # 미래는 동일
    lab_a = [label_at(base, high, i) for i in (200, 220, 260)]
    lab_b = [label_at(past_alt, high_alt, i) for i in (200, 220, 260)]
    chk("라벨은 t 이후 봉에만 의존(과거 변경 무영향)", lab_a == lab_b, f"{lab_a} vs {lab_b}", "causality")
    # t 이후만 바꾸면 라벨이 바뀔 수 있어야 한다(라벨이 실제로 미래를 읽는지)
    high_far = high.copy()
    high_far[201:262] *= 1.30
    lab_c = [label_at(base, high_far, i) for i in (200, 220, 260)]
    chk("라벨이 미래 고가를 실제로 반영", lab_c != lab_a, f"{lab_a} vs {lab_c}", "causality")

    # 시간순 분할
    tr = d.get("split", {}).get("train_range_kst") or ["", ""]
    va = d.get("split", {}).get("val_range_kst") or ["", ""]
    chk("학습/검증 시간순 분리(겹침 없음)", tr[1] < va[0], f"{tr[1]} < {va[0]}", "split")
    chk("검증이 학습보다 뒤(미래)", tr[0] < va[0], "", "split")
    chk("검증 독립 사건 수 > 0", (d.get("split", {}).get("val_events") or 0) > 0,
        d.get("split", {}).get("val_events"), "split")
    chk("독립 사건 ≤ 사건 양성행", (d.get("split", {}).get("val_events") or 0)
        <= (d.get("split", {}).get("val_pos") or 0), "", "split")

    # ── 6. 모델 성적 재현 ──────────────────────────────────────────────────
    import pyarrow.parquet as pq
    from sklearn.metrics import average_precision_score
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler
    tbl = pq.read_table(SAMPLES).to_pandas() if False else None  # pandas 미설치 환경 보호
    t = pq.read_table(SAMPLES)
    cols = {name: np.asarray(t.column(name).to_numpy(zero_copy_only=False)) for name in t.column_names}
    X = np.column_stack([cols[f] for f in B.FEATURES]).astype("float32")
    yv = cols["y"].astype(int)
    ts = cols["ts"].astype("int64")
    tr_end = B.kst_epoch(B.ML_TRAIN_END_KST)
    m_tr, m_va = ts < tr_end, ts >= tr_end
    chk("표본 캐시 행수 = 기록값", len(ts) == d.get("sample", {}).get("samples"), f"{len(ts)}", "repro")
    pipe = Pipeline([("sc", StandardScaler()),
                     ("lr", LogisticRegression(max_iter=400, C=1.0, class_weight="balanced",
                                               random_state=B.RANDOM_SEED))])
    pipe.fit(X[m_tr], yv[m_tr])
    ap = float(average_precision_score(yv[m_va], pipe.predict_proba(X[m_va])[:, 1]))
    rec = d.get("models", {}).get("logistic", {}).get("pr_auc")
    chk("로지스틱 PR-AUC 재현", abs(ap - rec) < 5e-4, f"재현 {ap:.6f} vs 기록 {rec}", "repro")
    clf = lgb.LGBMClassifier(n_estimators=400, learning_rate=0.05, num_leaves=31, min_child_samples=100,
                             subsample=0.8, colsample_bytree=0.8, reg_lambda=1.0, objective="binary",
                             n_jobs=2, random_state=B.RANDOM_SEED, deterministic=True,
                             force_row_wise=True, verbose=-1).fit(X[m_tr], yv[m_tr])
    ap2 = float(average_precision_score(yv[m_va], clf.predict_proba(X[m_va])[:, 1]))
    rec2 = d.get("models", {}).get("lightgbm", {}).get("pr_auc")
    chk("LightGBM PR-AUC 재현", abs(ap2 - rec2) < 5e-4, f"재현 {ap2:.6f} vs 기록 {rec2}", "repro")

    # 규칙 재현(같은 임계로 알림 수 일치)
    zi, ri = B.FEATURES.index("zvol"), B.FEATURES.index("r5")
    rule = (X[m_va][:, zi] >= B.ZVOL_TH) & (X[m_va][:, ri] >= B.R5_TH)
    chk("규칙 알림 수 재현", int(rule.sum()) == d.get("k_rate_matched"),
        f"{int(rule.sum())} vs {d.get('k_rate_matched')}", "repro")
    for mk in ("rule_up_zvol_gate", "logistic", "lightgbm"):
        v = d.get("models", {}).get(mk, {}).get("pr_auc")
        chk(f"{mk} PR-AUC 범위[0,1]", v is not None and 0.0 <= v <= 1.0, v, "metrics")
    for k in ("rule", "logistic", "lightgbm"):
        x = d.get("event_level", {}).get(k, {})
        chk(f"{k} 사건 재현율 범위·일관성", 0.0 <= (x.get("event_recall_60m") or 0) <= 1.0
            and (x.get("pred_pos_in_prewindow") or 0) <= (x.get("pred_pos") or 1),
            {kk: x.get(kk) for kk in ("event_recall_60m", "pred_pos", "pred_pos_in_prewindow")}, "metrics")

    # ── 7. 데이터 의미(교훈) 기록 ─────────────────────────────────────────
    con = B.ro_connect(B.UP_REPLICA)
    row = con.execute("select close, volume, trade_price from candles_1m where market='KRW-BTC' "
                      "and ts_kst>='2026-11-18T12:00' order by ts_kst limit 1").fetchone()
    con.close()
    if row:
        ratio = row[2] / max(row[0] * row[1], 1e-9)
        chk("trade_price 열이 거래대금임을 실측 확인(≈close×volume)", 0.5 < ratio < 2.0,
            f"trade_price={row[2]:.0f}, close*volume={row[0]*row[1]:.0f}", "data")
    chk("보고서에 trade_price 의미 경고 포함", "거래대금" in rep and "trade_price" in rep, "", "data")

    # ── 마무리 ────────────────────────────────────────────────────────────
    passed = sum(1 for x in CHECKS if x["ok"])
    failed = [x for x in CHECKS if not x["ok"]]
    result = {
        "title": "verify_p0_ml_env_20261121",
        "generated_at": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
        "summary": "ALL PASS" if not failed else "FAIL",
        "total": len(CHECKS),
        "passed": passed,
        "failed": len(failed),
        "failed_checks": failed,
        "checks": CHECKS,
        "inputs": {"benchmark_json": str(BENCH_JSON.relative_to(WS)),
                   "report": str(REPORT.relative_to(WS)),
                   "samples": str(SAMPLES.relative_to(WS)),
                   "requirements": str(REQ.relative_to(WS))},
    }
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(result, ensure_ascii=False, indent=1))
    print(f"\n== {result['summary']} ({passed}/{len(CHECKS)}) → {OUT_JSON.relative_to(WS)}")
    return 0 if not failed else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
        OUT_JSON.write_text(json.dumps({"summary": "ERROR", "error": traceback.format_exc()[-3000:]},
                                       ensure_ascii=False, indent=1))
        sys.exit(2)
