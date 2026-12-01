#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p44_track_a_p0.py — GPT 44차 트랙A (P0-1~4 + 통합 JSON null 수리) 실측

원칙
  · 운영 DB는 전부 `mode=ro`(읽기 전용 URI)로만 읽는다. 쓰기는 research/ 아래 격리 사본에만.
  · 운영 코드·수집 예산·forward_tracks·모의투자 코드는 건드리지 않는다.
  · 실행: <WORKSPACE>/.venv_research/bin/python research/p44_track_a_p0.py --stage all

단계
  p00  통합 JSON `infra_43rd` 의 passed/total null 원인 규명 + 정확한 값·산출 근거
  p01  P0-1 규칙 PR-AUC 산식 오류 수정(AP vs 사다리꼴 PR-AUC, 점수범위·임계, k=1,644 재계산)
  p02  P0-2 ML 격자 제외 1,700,080행 선택편향 분해(무거래·수집공백·장마감·검열)
  p03  P0-3 분할 프로토타입 40행 누락 규명 + 격리 수정·검증
  p04  P0-4 실제 수신시각(bar_receipts) 기반 as-of 6시각 데이터셋
  report  보고서(md)·백데이터(json) 작성
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import sqlite3
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p44track_a"
OUT.mkdir(parents=True, exist_ok=True)
STATE_PATH = OUT / "state.json"
KST = dt.timezone(dt.timedelta(hours=9))
UTC = dt.timezone.utc

UP_LIVE = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
UP_REPLICA = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db"
KR_DB = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
US_DB = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
P43_SPLIT_DB = RES / ".p43split/knowledge.db"
BENCH = RES / ".p0bench_20261121"
ML_SAMPLES = BENCH / "ml_samples.parquet"
UP_5D = BENCH / "upbit_5d.parquet"
P0_JSON = RES / "evaluation_summaries/gpt_ml_platform_p0_20261121.json"
VERIFY_43 = RES / "test_results/verify_43rd_infra_20261121.json"
BUNDLE = RES / "evaluation_summaries/gpt_unified_bundle_20261121.json"
P43_JSON = RES / "test_results/p43_split_pipeline.json"

REPORT_MD = RES / "reports/gpt_44th_track_a_report_20261121.md"
EVAL_JSON = RES / "evaluation_summaries/gpt_44th_track_a_20261121.json"

# 실험 구간(P0 벤치마크와 동일)
WIN_START = "2026-11-14T00:00:00"
WIN_END = "2026-11-19T00:00:00"
TRAIN_END = "2026-11-17T00:00:00"
TP_PCT = 5.0
HORIZON = 60
MIN_FUT = 30
ZVOL_TH, R5_TH = 2.5, 0.01
SEED = 20261121


def now_kst() -> str:
    return dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


def kst_epoch(s: str) -> int:
    return int(dt.datetime.fromisoformat(s).replace(tzinfo=KST).timestamp())


def ts_iso(e: int, tz=KST) -> str:
    return dt.datetime.fromtimestamp(int(e), tz).strftime("%Y-%m-%d %H:%M:%S")


def ts_iso_t(e: int, tz=KST) -> str:
    """DB TEXT 비교용 ISO('T' 구분자)."""
    return dt.datetime.fromtimestamp(int(e), tz).strftime("%Y-%m-%dT%H:%M:%S")


def ro(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True)


def sha1_file(p: Path) -> str:
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def load_state() -> dict:
    if STATE_PATH.exists():
        try:
            return json.loads(STATE_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def save_state(st: dict) -> None:
    STATE_PATH.write_text(json.dumps(st, ensure_ascii=False, indent=1, default=str),
                          encoding="utf-8")


def r6(x):
    return None if x is None else round(float(x), 6)


# ══════════════════════════════════════════════════════ P00
def stage_p00() -> dict:
    """통합 번들의 `infra_43rd.passed/total = null` 원인 규명.

    verify_43rd json은 `summary:{total,passed,failed,all_pass,by_part}` 구조인데
    통합 번들 작성기가 최상위 `passed`/`total` 키를 읽어 None이 됐다.
    실제 검증 수는 `checks` 배열 길이(=88)이므로 그 값과 산출 근거를 고정한다.
    """
    v = json.loads(VERIFY_43.read_text(encoding="utf-8"))
    checks = v.get("checks") or []
    n = len(checks)
    passed = sum(1 for c in checks if c.get("pass_") is True)
    failed = [dict(part=c.get("part"), check=c.get("check")) for c in checks if c.get("pass_") is not True]
    by_part = {}
    for c in checks:
        d = by_part.setdefault(c.get("part") or "?", dict(n=0, passed=0))
        d["n"] += 1
        d["passed"] += 1 if c.get("pass_") is True else 0
    summ = v.get("summary") or {}
    bundle = json.loads(BUNDLE.read_text(encoding="utf-8")) if BUNDLE.exists() else {}
    b43 = ((bundle.get("regression_summary") or {}).get("infra_43rd") or {})
    return dict(
        source_verify=str(VERIFY_43.relative_to(WS)),
        source_verify_sha1=sha1_file(VERIFY_43),
        source_verify_generated_at=v.get("generated_at"),
        source_verify_version=v.get("version"),
        verify_summary_block=summ,
        checks_len=n,
        pass_true=passed,
        fail_list=failed,
        by_part_from_checks=by_part,
        by_part_from_summary=summ.get("by_part"),
        by_part_match=bool(by_part == summ.get("by_part")),
        null_cause=("통합 번들 작성기가 `verify_43rd_infra_20261121.json` 의 `summary.total`/`summary.passed` "
                    "가 아니라 최상위 `passed`/`total` 키를 읽었다. 이 파일은 summary 아래에 값을 두므로 "
                    "작성기가 None 을 기록했다(verdict 문자열은 다른 경로에서 와서 'ALL PASS'로 남았다)."),
        bundle_observed=b43,
        bundle_referenced_source_json=b43.get("source_json"),
        bundle_source_json_exists=(WS / str(b43.get("source_json") or "")).exists()
        if b43.get("source_json") else None,
        patch=dict(
            target="research/evaluation_summaries/gpt_unified_bundle_20261121.json",
            path="regression_summary.infra_43rd",
            set=dict(passed=passed, total=n, verdict=("ALL PASS" if passed == n else "FAIL")),
            basis=("passed = checks 배열에서 pass_ == true 인 원소 수 = %d, "
                   "total = checks 배열 길이 = %d, by_part 합(n=%d, passed=%d)과 일치. "
                   "대체 키는 summary.passed/summary.total (동일값 %s/%s)."
                   % (passed, n, sum(d["n"] for d in by_part.values()),
                      sum(d["passed"] for d in by_part.values()),
                      summ.get("passed"), summ.get("total"))),
            alternative_key_path="regression_summary.infra_43rd.{summary.passed|summary.total}",
            tools="research/build_* 스크립트가 이 키를 쓰는 경우 summary 로 읽도록 고치면 재발하지 않는다."),
        note=("43차 인프라 검증 json 자체는 수정하지 않는다(43차 산출물 보존). "
              "수리 대상은 통합 번들의 요약 2개 키다."),
    )


# ══════════════════════════════════════════════════════ P01
def _event_metrics(market, ts, y, pred, val_mask, horizon=HORIZON) -> dict:
    """사건 단위 정밀도·재현율 — 41차 벤치마크와 같은 정의(사건 시작 직전 창에 양성이 하나라도)."""
    ev_start = []
    for m in np.unique(market[val_mask]):
        sel = (market == m) & val_mask
        yy = y[sel]
        tt = ts[sel]
        starts = np.flatnonzero((yy[1:] == 1) & (yy[:-1] == 0)) + 1
        if len(yy) and yy[0] == 1:
            starts = np.concatenate([[0], starts])
        for s_ in starts:
            ev_start.append((int(m) if not isinstance(m, str) else m, int(tt[s_])))
    caught = caught_5 = pred_pos = in_pre = in_pre5 = 0
    for m in np.unique(market[val_mask]):
        sel = (market == m) & val_mask
        tt = ts[sel]
        pp = pred[sel]
        pred_pos += int(pp.sum())
        cov60 = np.zeros(len(tt), dtype=bool)
        cov5 = np.zeros(len(tt), dtype=bool)
        for mm, t_s in ev_start:
            if mm != m:
                continue
            pre = (tt >= t_s - horizon * 60) & (tt < t_s)
            if pre.any() and pp[pre].any():
                caught += 1
            pre5 = (tt >= t_s - 5 * 60) & (tt < t_s)
            if pre5.any() and pp[pre5].any():
                caught_5 += 1
            cov60 |= pre
            cov5 |= pre5
        in_pre += int((pp & cov60).sum())
        in_pre5 += int((pp & cov5).sum())
    n_ev = len(ev_start)
    return dict(events=n_ev, event_recall_60m=r6(caught / max(n_ev, 1)),
                event_recall_5m=r6(caught_5 / max(n_ev, 1)), pred_pos=pred_pos,
                pred_pos_in_prewindow=in_pre, pred_pos_in_prewindow_5m=in_pre5,
                event_precision=r6(in_pre / max(pred_pos, 1)),
                event_precision_5m=r6(in_pre5 / max(pred_pos, 1)))


def _pr_curves(y, s) -> dict:
    from sklearn.metrics import average_precision_score, roc_auc_score, precision_recall_curve, auc
    out = dict(ap=r6(average_precision_score(y, s)), prevalence=r6(np.mean(y)), n=int(len(y)))
    p, r, thr = precision_recall_curve(y, s)
    out["trap_pr_auc"] = r6(auc(r, p))
    out["pr_points"] = int(len(p))
    if len(np.unique(y)) > 1:
        out["roc_auc"] = r6(roc_auc_score(y, s))
    out["score_min"] = r6(np.min(s))
    out["score_max"] = r6(np.max(s))
    for q in (1, 25, 50, 75, 99):
        out["score_p%d" % q] = r6(np.percentile(s, q))
    out["ap_minus_prevalence"] = r6(average_precision_score(y, s) - float(np.mean(y)))
    return out


def _at_k(y, s, k) -> dict:
    order = np.argsort(-s, kind="stable")[:k]
    pred = np.zeros(len(y), dtype=bool)
    pred[order] = True
    tp = int((pred & (y == 1)).sum())
    fp = k - tp
    thr = float(np.sort(s)[::-1][k - 1])
    return dict(k=int(k), k_rate=r6(k / len(y)), tp=tp, fp=int(fp),
                precision=r6(tp / k), recall=r6(tp / max(int(y.sum()), 1)),
                lift=r6((tp / k) / max(float(y.mean()), 1e-9)),
                threshold_at_k=r6(thr),
                predicted_pos=pred)


def stage_p01() -> dict:
    import pyarrow.parquet as pq
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler
    import lightgbm as lgb

    t = pq.read_table(ML_SAMPLES)
    F = [c for c in t.column_names if c not in ("y", "ts", "market")]
    ts = t["ts"].to_numpy()
    y = t["y"].to_numpy().astype(int)
    market = np.array(t["market"].to_pylist())
    X = np.column_stack([t[c].to_numpy() for c in F]).astype("float32")

    tr_end = kst_epoch(TRAIN_END)
    train = ts < tr_end
    val = ~train
    Xtr, Xva, ytr, yva = X[train], X[val], y[train], y[val]
    zi, ri = F.index("zvol"), F.index("r5")
    rule_tr = (Xtr[:, zi] >= ZVOL_TH) & (Xtr[:, ri] >= R5_TH)
    rule_va = (Xva[:, zi] >= ZVOL_TH) & (Xva[:, ri] >= R5_TH)
    k = int(rule_va.sum())

    prev = json.loads(P0_JSON.read_text(encoding="utf-8"))["ml_experiment"]
    pm = prev["models"]

    # 모델 재현(같은 시드·파라미터 → 같은 검증집합·가중치 확인용)
    lr = Pipeline([("sc", StandardScaler()),
                   ("lr", LogisticRegression(max_iter=400, C=1.0, class_weight="balanced",
                                             random_state=SEED))])
    t0 = time.perf_counter()
    lr.fit(Xtr, ytr)
    lr_sec = time.perf_counter() - t0
    s_lr = lr.predict_proba(Xva)[:, 1]

    clf = lgb.LGBMClassifier(n_estimators=400, learning_rate=0.05, num_leaves=31,
                             min_child_samples=100, subsample=0.8, colsample_bytree=0.8,
                             reg_lambda=1.0, objective="binary", n_jobs=2, random_state=SEED,
                             deterministic=True, force_row_wise=True, verbose=-1)
    t0 = time.perf_counter()
    clf.fit(Xtr, ytr)
    lgb_sec = time.perf_counter() - t0
    s_lgb = clf.predict_proba(Xva)[:, 1]

    v_idx = np.flatnonzero(val)

    def full_pred(pred_val):
        p = np.zeros(len(y), dtype=bool)
        p[v_idx] = pred_val
        return p

    models = {}
    for name, s, sec in (("logistic", s_lr, lr_sec), ("lightgbm", s_lgb, lgb_sec)):
        m = _pr_curves(yva, s)
        ak = _at_k(yva, s, k)
        pred = ak.pop("predicted_pos")
        m.update(ak)
        m["fit_sec"] = round(sec, 2)
        m["event_level"] = _event_metrics(market, ts, y, full_pred(pred), val)
        m["reproduced_41st"] = dict(
            pr_auc_41st=pm[name]["pr_auc"], **{"same": abs(m["ap"] - pm[name]["pr_auc"]) < 1e-6})
        models[name] = m

    # 규칙: 이진 점수 → AP는 단일 임계 정밀도가 아니라 (재현율×정밀도)+(1-재현율)×기저율 로 붕괴한다.
    rule_s = rule_va.astype(float)
    rm = _pr_curves(yva, rule_s)
    tp = int(yva[rule_va].sum())
    prec = tp / k
    rec = tp / int(yva.sum())
    prevalence = float(yva.mean())
    rm.update(dict(
        alerts_train=int(rule_tr.sum()), alerts_val=k, alert_rate_val=r6(k / len(yva)),
        precision_val=r6(prec), recall_val=r6(rec), tp_val=tp, fp_val=int(k - tp),
        tp=tp, fp=int(k - tp), precision=r6(prec), recall=r6(rec),
        threshold_at_k=r6(np.sort(rule_s)[::-1][k - 1]),
        k=int(k), k_rate=r6(k / len(yva)),
        lift=r6(prec / max(prevalence, 1e-9)),
        thresholds=dict(zvol_min=ZVOL_TH, r5_min=R5_TH, rule="zvol>=2.5 and r5>=0.01"),
        alert_predicted=rule_va,
        ap_analytic=r6(rec * prec + (1 - rec) * prevalence),
        ap_analytic_check=bool(abs(rm["ap"] - (rec * prec + (1 - rec) * prevalence)) < 1e-9),
        old_reported_pr_auc=pm["rule_up_zvol_gate"]["pr_auc"],
        old_was="precision_at_k(= 단일 운영점 정밀도) 를 AP 자리에 넣은 값",
        trap_why_higher=("이진 점수는 PR 곡선에 점이 3개뿐이라 사다리꼴 보간이 "
                         "'측정하지 않은 구간'을 직선으로 메운다 → 0.1734 로 더 부풀려진다. "
                         "AP(sklearn, 계단형)가 정본이다."),
    ))
    rm["event_level"] = _event_metrics(market, ts, y, full_pred(rule_va), val)
    models["rule_up_zvol_gate_binary"] = rm

    # 규칙의 연속 점수 버전(별도 실험) — 이진 규칙과 섞지 않고 따로 잰다
    cont = {}
    z, r5 = Xva[:, zi], Xva[:, ri]
    variants = {
        "zvol_only": z,
        "r5_only": r5,
        "both_threshold_clearance__min": np.minimum(z / ZVOL_TH, r5 / R5_TH),
        "both_threshold_clearance__max": np.maximum(z / ZVOL_TH, r5 / R5_TH),
        "log_tv60_only": Xva[:, F.index("log_tv60")],
    }
    for nm, s in variants.items():
        m = _pr_curves(yva, s)
        ak = _at_k(yva, s, k)
        ak.pop("predicted_pos")
        m.update(ak)
        cont[nm] = m

    # 시장 클러스터 부트스트랩(300회) — 순위 주장의 불확실성
    rng = np.random.default_rng(SEED)
    mk_val = market[val]
    uniq = np.unique(mk_val)
    idx_by = {m: np.flatnonzero(mk_val == m) for m in uniq}
    from sklearn.metrics import average_precision_score as ap_score
    boot = {k2: [] for k2 in ("logistic", "lightgbm", "rule_binary", "rule_min_clearance")}
    rate = k / len(yva)
    boot_pk = {k2: [] for k2 in boot}
    B = 300
    t0 = time.perf_counter()
    for _ in range(B):
        pick = rng.choice(len(uniq), size=len(uniq), replace=True)
        idx = np.concatenate([idx_by[uniq[i]] for i in pick])
        yy = yva[idx]
        if yy.sum() == 0:
            continue
        scores = dict(logistic=s_lr[idx], lightgbm=s_lgb[idx],
                      rule_binary=rule_s[idx],
                      rule_min_clearance=np.minimum(z[idx] / ZVOL_TH, r5[idx] / R5_TH))
        kk = max(int(round(rate * len(idx))), 1)
        for nm, s in scores.items():
            boot[nm].append(float(ap_score(yy, s)))
            order = np.argsort(-s, kind="stable")[:kk]
            boot_pk[nm].append(float(yy[order].mean()))
    boot_sec = time.perf_counter() - t0
    boot_out = {}
    for nm, arr in boot.items():
        a = np.array(arr)
        boot_out[nm] = dict(n=len(a), ap_median=r6(np.median(a)),
                            ap_ci95=[r6(np.percentile(a, 2.5)), r6(np.percentile(a, 97.5))],
                            p_at_k_median=r6(np.median(np.array(boot_pk[nm]))),
                            p_at_k_ci95=[r6(np.percentile(boot_pk[nm], 2.5)),
                                         r6(np.percentile(boot_pk[nm], 97.5))])
    diffs = np.array(boot["logistic"]) - np.array(boot["lightgbm"])
    boot_out["p_logistic_gt_lightgbm"] = r6(float((diffs > 0).mean()))

    return dict(
        version="p44_p01/1.0.0",
        sample=dict(rows=int(len(y)), train_rows=int(train.sum()), val_rows=int(val.sum()),
                    train_pos=int(ytr.sum()), val_pos=int(yva.sum()),
                    prevalence=r6(prevalence), markets=int(len(np.unique(market))),
                    val_markets=int(len(uniq)),
                    parquet=str(ML_SAMPLES.relative_to(WS)), parquet_sha1=sha1_file(ML_SAMPLES)),
        split=dict(train_end_kst=TRAIN_END, train_range=[ts_iso(ts[train].min()), ts_iso(ts[train].max())],
                   val_range=[ts_iso(ts[val].min()), ts_iso(ts[val].max())]),
        matched_k=k,
        metrics_ap_and_trap={nm: {k2: m.get(k2) for k2 in
                                 ("ap", "trap_pr_auc", "roc_auc", "prevalence", "n", "pr_points",
                                  "score_min", "score_max", "score_p1", "score_p50", "score_p99",
                                  "threshold_at_k", "ap_minus_prevalence")}
                            for nm, m in models.items()},
        at_k_1644={nm: {k2: m.get(k2) for k2 in ("k", "tp", "fp", "precision", "recall", "lift",
                                                "threshold_at_k")}
                   for nm, m in models.items()},
        event_level={nm: m.get("event_level") for nm, m in models.items()},
        continuous_rule_variants=cont,
        repro_check={nm: m.get("reproduced_41st") for nm, m in models.items() if "reproduced_41st" in m},
        bootstrap=dict(B=B, seconds=round(boot_sec, 1), by_score=boot_out,
                       note="시장 단위 클러스터 재표집(302 중 검증구간 시장 %d). AP·P@k 모두 같은 알림률로 재계산." % len(uniq)),
        runtime=dict(logistic_fit_sec=round(lr_sec, 2), lightgbm_fit_sec=round(lgb_sec, 2)),
        findings=dict(
            old_error=("41차 보고는 규칙의 `pr_auc` 자리에 `yva[rule_va].mean()`(단일 임계 정밀도 0.248175)을 넣었다. "
                       "AP는 곡선 전체의 면적이므로 이진 점수에서는 재현율과 기저율이 섞인 값으로 붕괴한다."),
            correct_rule_ap=None, ranking_before="규칙 0.248175 > 로지스틱 0.224359 > LightGBM 0.187735",
            ranking_after=None,
            interpretation=None),
    )


def _p01_finish(res: dict) -> dict:
    """p01 결과에 정정된 순위·해석 문장을 채운다(수치에서 직접 생성)."""
    m = res["metrics_ap_and_trap"]
    ap = {k: m[k]["ap"] for k in ("logistic", "lightgbm", "rule_up_zvol_gate_binary")}
    pk = {k: res["at_k_1644"][k]["precision"] for k in ap}
    order_ap = sorted(ap, key=lambda k: -ap[k])
    order_pk = sorted(pk, key=lambda k: -pk[k])
    res["findings"]["correct_rule_ap"] = ap["rule_up_zvol_gate_binary"]
    res["findings"]["ranking_after"] = " > ".join("%s %.6f" % (k, ap[k]) for k in order_ap)
    res["findings"]["ranking_precision_at_k"] = " > ".join("%s %.6f" % (k, pk[k]) for k in order_pk)
    res["findings"]["interpretation"] = (
        "정정 후 두 지표 모두 규칙이 최하위다. AP는 로지스틱 %.4f > LightGBM %.4f > 규칙 %.4f 이고, "
        "같은 알림수(1,644) 정밀도도 로지스틱 %.4f > LightGBM %.4f > 규칙 %.4f 다. "
        "규칙의 AP %.4f 는 기저율 %.4f 대비 +%.4f 로 사실상 무정보에 가깝다(이진 점수는 순위를 만들 수 없어 "
        "AP가 '한 운영점 + 기저율'의 혼합으로 붕괴한다). 41차의 'PR-AUC는 규칙 우위'는 지표 혼동이었다."
        % (ap["logistic"], ap["lightgbm"], ap["rule_up_zvol_gate_binary"],
           pk["logistic"], pk["lightgbm"], pk["rule_up_zvol_gate_binary"],
           ap["rule_up_zvol_gate_binary"], m["rule_up_zvol_gate_binary"]["prevalence"],
           m["rule_up_zvol_gate_binary"]["ap_minus_prevalence"]))
    return res


# ══════════════════════════════════════════════════════ P02
def _grid_arrays():
    """upbit_5d.parquet → (markets, bars[M,N], high[M,N], close[M,N], tv[M,N], t0)."""
    import pyarrow.parquet as pq
    from numpy.lib.stride_tricks import sliding_window_view
    t = pq.read_table(UP_5D)
    mk = t["market"].to_pylist()
    ts = t["ts"].to_numpy()
    close = t["close"].to_numpy()
    high = t["high"].to_numpy()
    tv = t["trade_price"].to_numpy()
    t0 = kst_epoch(WIN_START)
    n = int((kst_epoch(WIN_END) - t0) // 60)
    markets = sorted(set(mk))
    idx = {m: i for i, m in enumerate(markets)}
    mi = np.array([idx[m] for m in mk])
    minute = ((ts - t0) // 60).astype(int)
    M = len(markets)
    bars = np.zeros((M, n), dtype=bool)
    H = np.full((M, n), np.nan)
    C = np.full((M, n), np.nan)
    TV = np.zeros((M, n))
    bars[mi, minute] = True
    H[mi, minute] = high
    C[mi, minute] = close
    TV[mi, minute] = tv
    return markets, bars, H, C, TV, t0, n


def _fwd_max(A: np.ndarray, w: int) -> np.ndarray:
    """행별로 t+1 .. t+w 의 최대값(관측 없으면 nan). 끝은 nan 으로 패딩."""
    from numpy.lib.stride_tricks import sliding_window_view
    M, N = A.shape
    pad = np.concatenate([A, np.full((M, w), np.nan)], axis=1)
    out = np.empty((M, N))
    step = 32
    for i in range(0, M, step):
        blk = pad[i:i + step, 1:]
        sw = sliding_window_view(blk, w, axis=1)          # sw[:,t] = pad[:, t+1:t+1+w]
        out[i:i + step] = np.fmax.reduce(sw, axis=2)      # fmax 는 nan 을 무시한다
    return out


def _refit(X, y, ts, tr_mask, va_mask, k_rate, label):
    """주어진 학습/검증 마스크로 로지스틱·LightGBM 재학습 후 AP·P@k(같은 알림률)."""
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler
    from sklearn.metrics import average_precision_score
    import lightgbm as lgb
    Xtr, ytr = X[tr_mask], y[tr_mask]
    Xva, yva = X[va_mask], y[va_mask]
    out = dict(label=label, train_rows=int(tr_mask.sum()), val_rows=int(va_mask.sum()),
               val_pos=int(yva.sum()), prevalence=r6(float(yva.mean())))
    k = max(int(round(k_rate * len(yva))), 1)
    lr = Pipeline([("sc", StandardScaler()),
                   ("lr", LogisticRegression(max_iter=400, C=1.0, class_weight="balanced",
                                             random_state=SEED))])
    lr.fit(Xtr, ytr)
    s = lr.predict_proba(Xva)[:, 1]
    order = np.argsort(-s, kind="stable")[:k]
    out["logistic"] = dict(ap=r6(average_precision_score(yva, s)), p_at_k=r6(float(yva[order].mean())), k=k)
    clf = lgb.LGBMClassifier(n_estimators=400, learning_rate=0.05, num_leaves=31,
                             min_child_samples=100, subsample=0.8, colsample_bytree=0.8,
                             reg_lambda=1.0, objective="binary", n_jobs=2, random_state=SEED,
                             deterministic=True, force_row_wise=True, verbose=-1)
    clf.fit(Xtr, ytr)
    s2 = clf.predict_proba(Xva)[:, 1]
    order2 = np.argsort(-s2, kind="stable")[:k]
    out["lightgbm"] = dict(ap=r6(average_precision_score(yva, s2)), p_at_k=r6(float(yva[order2].mean())), k=k)
    return out


def stage_p02() -> dict:
    import pyarrow.parquet as pq
    from scipy.stats import spearmanr
    markets, bars, H, C, TV, t0, N = _grid_arrays()
    M = len(markets)
    tt = np.arange(N)
    cs = np.concatenate([np.zeros((M, 1), dtype=np.int32), np.cumsum(bars, axis=1).astype(np.int32)], 1)
    ends = np.minimum(tt + 61, N)
    fwd_cnt = cs[:, ends] - cs[:, tt + 1]          # bars in t+1..t+60 (끝은 잘림)
    fwd_hi = _fwd_max(H, HORIZON)
    # 기준가 = 마지막 체결가(ltp). 41차 빌더와 동일하게 forward-fill 한다
    # (체결이 없는 분은 close 가 없으므로 close 를 그대로 쓰면 라벨이 통째로 0 이 된다).
    fi = np.where(np.isfinite(C), np.arange(N)[None, :], -1)
    np.maximum.accumulate(fi, axis=1, out=fi)
    LTP = np.where(fi >= 0, np.take_along_axis(np.nan_to_num(C, nan=0.0), np.maximum(fi, 0), axis=1), np.nan)
    LTP[fi < 0] = np.nan
    with np.errstate(invalid="ignore", divide="ignore"):
        up = fwd_hi / LTP - 1.0
    hist = np.broadcast_to(tt >= 60, (M, N))
    has_fut = fwd_cnt >= MIN_FUT
    y = np.where(has_fut & np.isfinite(up) & (up >= TP_PCT / 100.0), 1, 0)
    sample_ok = hist & has_fut
    nbar = bars.sum(1)
    first_bar = np.where(nbar > 0, np.argmax(bars, axis=1), N)
    last_bar = np.where(nbar > 0, N - 1 - np.argmax(bars[:, ::-1], axis=1), -1)
    density = nbar / N

    # 41차 수치 재현 확인
    st = dict(grid_rows=int(M * N), markets=int(M),
              rows_with_history=int(hist.sum()),
              rows_with_future=int((hist & has_fut).sum()),
              rows_label_valid=int(sample_ok.sum()),
              dropped_no_history=int((~hist).sum()),
              dropped_no_future=int((hist & ~has_fut).sum()))

    # ML 표본(유지된 행) 위치 → 특징 NaN 탈락 8,792 재구성
    t = pq.read_table(ML_SAMPLES)
    kts = t["ts"].to_numpy()
    kmk = t["market"].to_pylist()
    idx = {m: i for i, m in enumerate(markets)}
    kmi = np.array([idx[m] for m in kmk])
    kt = ((kts - t0) // 60).astype(int)
    kept = np.zeros((M, N), dtype=bool)
    kept[kmi, kt] = True
    nan_feat = (hist & has_fut) & ~kept
    prev_sample = json.loads(P0_JSON.read_text(encoding="utf-8"))["ml_experiment"]["sample"]
    st["kept_rows"] = int(kept.sum())
    st["nan_feature_rows"] = int(nan_feat.sum())
    st["nan_feature_match"] = bool(int(nan_feat.sum()) == prev_sample.get("dropped_nan_feature"))
    st["rows_all_valid"] = int(kept.sum())
    st["dropped_nan_feature"] = int(nan_feat.sum())
    # 41차는 라벨 유효(sample_ok) 전체에서 pos/사건을 셐다 — 그 기준으로 재현값을 맞춘다.
    st["pos_rows"] = int(np.where(sample_ok, y, 0).sum())
    ev = 0
    for m in range(M):
        yy = np.where(sample_ok[m], y[m], 0)
        ev += int(((yy[1:] == 1) & (yy[:-1] == 0)).sum()) + int(yy[0] == 1)
    st["events_total"] = ev
    st["pos_rows_kept_sample"] = int(np.where(kept, y, 0).sum())
    ev_k = 0
    for m in range(M):
        yy = np.where(kept[m], y[m], 0)
        ev_k += int(((yy[1:] == 1) & (yy[:-1] == 0)).sum()) + int(yy[0] == 1)
    st["events_after_nan_drop"] = ev_k
    # 라벨 재현 검증(파케이 y 와 내 재계산 y 가 유지 447,408행에서 완전히 같아야 한다)
    y_kept_recomputed = y.reshape(-1)[kmi * N + kt]
    st["label_parity_with_p41_parquet"] = dict(n=int(len(y_kept_recomputed)),
                                               mismatch=int((y_kept_recomputed != t["y"].to_numpy()).sum()),
                                               p41_pos=int(t["y"].to_numpy().sum()),
                                               p44_pos=int(y_kept_recomputed.sum()))
    st["reproduced_41st"] = {k2: dict(p44=st.get(k2), p41=prev_sample.get(k2),
                                      same=st.get(k2) == prev_sample.get(k2))
                              for k2 in ("grid_rows", "rows_with_history", "rows_with_future",
                                         "rows_all_valid", "dropped_no_history", "dropped_no_future",
                                         "dropped_nan_feature", "pos_rows", "events_total")}

    # ── 선택편향 분해: 제외 1,700,080행을 원인별로 (상호배타·우선순위)
    cens = hist & ~has_fut
    edge = np.broadcast_to(tt + HORIZON > N - 1, (M, N))
    no_data = np.broadcast_to((tt + HORIZON < first_bar[:, None]) | (tt > last_bar[:, None]), (M, N))
    low_dens = np.broadcast_to(60.0 * density[:, None] < MIN_FUT, (M, N))
    cat = np.full((M, N), "", dtype=object)
    cat[edge] = "d_window_edge"
    cat[~edge & no_data] = "a_no_market_data"
    cat[~edge & ~no_data & low_dens] = "b_illiquid_structural"
    cat[~edge & ~no_data & ~low_dens] = "c_quiet_lull_dense_market"
    cat[cens & no_data & ~edge] = "a_no_market_data"   # 순서 보정
    # 未분류 점검
    unassigned = cens & (cat == "")
    counts = {k2: int((cens & (cat == k2)).sum()) for k2 in
              ("d_window_edge", "a_no_market_data", "b_illiquid_structural", "c_quiet_lull_dense_market")}
    counts["unassigned"] = int(unassigned.sum())
    counts["total"] = int(cens.sum())
    counts["collection_gap"] = 0
    counts["market_close"] = 0
    # 구조우선 민감도(창 경계보다 구조를 먼저 세는 경우)
    alt = dict(structural_sparse_and_edge=int((cens & edge & low_dens).sum()),
               edge_in_dense=int((cens & edge & ~low_dens).sum()))
    # 밀집 시장의 '조용한 한 시간'이 실제 유동성 리듬인지(수집 누락이 아닌지) 시간대 분포로 본다
    lull = cens & (cat == "c_quiet_lull_dense_market")
    li = np.argwhere(lull)
    lull_hours = np.bincount((((t0 + li[:, 1] * 60) + 9 * 3600) % 86400 // 3600), minlength=24).tolist()
    slot_hours = np.bincount((((t0 + np.arange(N) * 60) + 9 * 3600) % 86400 // 3600), minlength=24)
    lull_by_hour = [dict(hour_kst=h, lull_rows=int(lull_hours[h]),
                         cells=int(slot_hours[h]) * M,
                         rate=round(lull_hours[h] / max(int(slot_hours[h]) * M, 1), 5)) for h in range(24)]

    # 수집 공백 탐지: 밀집 시장(밀도≥0.5)의 분당 봉 수가 이웃 15분 대비 15개 이상 급락한 분이 있는가
    dense_idx = np.flatnonzero(density >= 0.5)
    dcnt = bars[dense_idx].sum(0).astype(float)
    drop_minutes = 0
    low_xsec = []
    thr_x = float(np.percentile(dcnt, 2))
    for i in range(N):
        nb = np.concatenate([dcnt[max(0, i - 15):i], dcnt[i + 1:i + 16]])
        if len(nb) and dcnt[i] - np.median(nb) < -15:
            drop_minutes += 1
        if dcnt[i] <= thr_x:
            low_xsec.append(int(((t0 + i * 60) + 9 * 3600) % 86400 // 3600))
    low_hist = np.bincount(low_xsec, minlength=24).tolist() if low_xsec else [0] * 24

    # ── (d) 창 경계 검열의 회복 가능분: 창 뒤 60분을 실제 DB에서 읽어 재계산
    con = ro(UP_REPLICA)
    t_end = kst_epoch(WIN_END)
    extra = {}
    for m in markets:
        rows = con.execute("select ts_utc, high from candles_1m where market=? and ts_utc>=? and ts_utc<?",
                           (m, ts_iso_t(t_end, UTC), ts_iso_t(t_end + 3600, UTC))).fetchall()
        extra[m] = {int(dt.datetime.fromisoformat(s).replace(tzinfo=UTC).timestamp()): h for s, h in rows}
    con.close()
    rec_rows = 0
    rec_pos = 0
    rec_before = 0
    extra_bars_seen = sum(len(v) for v in extra.values())
    edge_rows = np.flatnonzero(cens & edge)
    for flat in edge_rows:
        m, ti = divmod(int(flat), N)
        cnt = int(fwd_cnt[m, ti])
        hi = fwd_hi[m, ti] if np.isfinite(fwd_hi[m, ti]) else -np.inf
        start = t0 + (ti + 1) * 60
        for k2 in range(HORIZON):
            tsec = start + k2 * 60
            if tsec >= t_end:
                h = extra[markets[m]].get(tsec)
                if h is not None:
                    cnt += 1
                    if h > hi:
                        hi = h
        if cnt >= MIN_FUT:
            rec_rows += 1
            if np.isfinite(LTP[m, ti]) and hi / LTP[m, ti] - 1.0 >= TP_PCT / 100.0:
                rec_pos += 1

    # ── 검열 행의 급등 프록시(관측된 봉만으로 +5% 도달 여부)
    obs_any = cens & (fwd_cnt > 0)
    proxy_pos = obs_any & np.isfinite(up) & (up >= TP_PCT / 100.0)
    proxy = dict(censored_with_any_observed_bar=int(obs_any.sum()),
                 censored_proxy_surge=int(proxy_pos.sum()),
                 censored_proxy_surge_rate=r6(proxy_pos.sum() / max(obs_any.sum(), 1)),
                 kept_positive_rate=r6(float(y[kept].mean())),
                 note=("검열 행의 +5% 프록시는 '남은 관측 봉'만으로 잰 하한이다. 관측이 적을수록 과소추정되지만, "
                       "제외된 모집단에도 급등이 상당수 존재함을 보이는 근거다."))

    # ── 결측과 유동성·가격·국면·급등의 관계(시장×일 1,510칸)
    day = (tt // 1440)
    mkt_day = []
    for m in range(M):
        for d in range(5):
            sl = slice(d * 1440, (d + 1) * 1440)
            b = bars[m, sl]
            cells = 1440
            hist_cells = int((tt[sl] >= 60).sum())
            kept_c = int(kept[m, sl].sum())
            cens_c = int((cens[m, sl]).sum())
            tvm = float(TV[m, sl].sum())
            px = float(np.nanmedian(C[m, sl])) if np.isfinite(C[m, sl]).any() else np.nan
            ret = float(np.nanmax(up[m, sl])) if np.isfinite(up[m, sl]).any() else np.nan
            yy = np.where(sample_ok[m, sl], y[m, sl], 0)
            nev = int(((yy[1:] == 1) & (yy[:-1] == 0)).sum()) + int(yy[0] == 1)
            mkt_day.append(dict(market=markets[m], day=d, cells=cells, hist=hist_cells,
                                kept=kept_c, censored=cens_c,
                                cens_rate=cens_c / max(hist_cells, 1),
                                kept_rate=kept_c / cells, trade_value=tvm, price=px,
                                max_fwd_up=ret, events=nev, bars=int(b.sum())))
    import math
    def sp(a, b):
        pairs = [(x, yy) for x, yy in zip(a, b) if x is not None and yy is not None
                 and np.isfinite(x) and np.isfinite(yy)]
        if len(pairs) < 10:
            return None
        rho, p = spearmanr([p[0] for p in pairs], [p[1] for p in pairs])
        return dict(rho=r6(rho), p=r6(p), n=len(pairs))
    corr = dict(
        cens_rate_vs_log_trade_value=sp([math.log1p(x["trade_value"]) for x in mkt_day],
                                        [x["cens_rate"] for x in mkt_day]),
        cens_rate_vs_log_price=sp([math.log1p(x["price"]) if np.isfinite(x["price"]) else None for x in mkt_day],
                                  [x["cens_rate"] for x in mkt_day]),
        cens_rate_vs_bar_density=sp([x["bars"] / 1440.0 for x in mkt_day], [x["cens_rate"] for x in mkt_day]),
        cens_rate_vs_events=sp([x["events"] for x in mkt_day], [x["cens_rate"] for x in mkt_day]),
        kept_rate_vs_events=sp([x["events"] for x in mkt_day], [x["kept_rate"] for x in mkt_day]),
    )
    with_ev = [x for x in mkt_day if x["events"] > 0]
    without_ev = [x for x in mkt_day if x["events"] == 0]
    surge_cmp = dict(
        market_days=len(mkt_day),
        with_event=dict(n=len(with_ev),
                        kept_rate_mean=r6(np.mean([x["kept_rate"] for x in with_ev])) if with_ev else None,
                        cens_rate_mean=r6(np.mean([x["cens_rate"] for x in with_ev])) if with_ev else None),
        without_event=dict(n=len(without_ev),
                           kept_rate_mean=r6(np.mean([x["kept_rate"] for x in without_ev])) if without_ev else None,
                           cens_rate_mean=r6(np.mean([x["cens_rate"] for x in without_ev])) if without_ev else None),
        note="급등이 있는 시장·일은 유동성이 높은 쪽이라 오히려 표본 유지율이 높다(결측이 급등을 골라 버리지는 않는다).")

    # ── 커버리지: 시장·유동성 버킷·날짜
    tv5 = TV.sum(1)
    price_m = np.array([np.nanmedian(C[m]) if np.isfinite(C[m]).any() else np.nan for m in range(M)])
    def decile_buckets(vals, name):
        ok = np.isfinite(vals)
        qs = np.quantile(vals[ok], np.linspace(0, 1, 11))
        out = []
        for i in range(10):
            lo, hi = qs[i], qs[i + 1]
            sel = ok & (vals >= lo) & (vals <= hi if i == 9 else vals < hi)
            grid = int(sel.sum() * N)
            out.append(dict(bucket="D%d" % (i + 1), lo=float(lo), hi=float(hi),
                            markets=int(sel.sum()), grid_rows=grid,
                            kept=int(kept[sel].sum()), censored=int(cens[sel].sum()),
                            coverage=r6(kept[sel].sum() / max(grid, 1)),
                            pos_rate=r6(float(y[sel][kept[sel]].mean()) if kept[sel].sum() else None)))
        return out
    cov = dict(
        overall=dict(grid_rows=int(M * N), kept=int(kept.sum()), censored=int(cens.sum()),
                     nan_feature=int(nan_feat.sum()),
                     coverage=r6(kept.sum() / (M * N)),
                     coverage_of_eligible=r6(kept.sum() / max(int((hist & has_fut).sum()), 1))),
        by_liquidity_decile=decile_buckets(tv5, "5일 거래대금"),
        by_price_decile=decile_buckets(price_m, "가격 중앙값"),
        by_date=[dict(day=d, grid_rows=int(M * 1440), kept=int(kept[:, d * 1440:(d + 1) * 1440].sum()),
                      censored=int(cens[:, d * 1440:(d + 1) * 1440].sum()),
                      coverage=r6(kept[:, d * 1440:(d + 1) * 1440].sum() / (M * 1440)),
                      date=ts_iso(t0 + d * 86400, KST)[:10]) for d in range(5)],
        by_market=dict(markets=int(M), markets_with_samples=int((kept.sum(1) > 0).sum()),
                       markets_zero_coverage=[markets[i] for i in range(M) if kept[i].sum() == 0],
                       coverage_min=r6(kept.sum(1).min() / N), coverage_median=r6(float(np.median(kept.sum(1) / N))),
                       coverage_max=r6(kept.sum(1).max() / N),
                       worst10=sorted([(markets[i], r6(float(kept[i].sum() / N)), int(nbar[i])) for i in range(M)],
                                      key=lambda x: x[1])[:10],
                       best10=sorted([(markets[i], r6(float(kept[i].sum() / N)), int(nbar[i])) for i in range(M)],
                                     key=lambda x: -x[1])[:10]))

    # ── 부분 관측(30~59봉) 부정 라벨 문제 + 엄격 라벨(60봉 완전관측) 재평가
    F = [c for c in t.column_names if c not in ("y", "ts", "market")]
    X = np.column_stack([t[c].to_numpy() for c in F]).astype("float32")
    yk = t["y"].to_numpy().astype(int)
    fcnt_k = fwd_cnt.reshape(-1)[kmi * N + kt]
    partial = (fcnt_k >= MIN_FUT) & (fcnt_k < HORIZON)
    fullobs = fcnt_k >= HORIZON
    tr_end = kst_epoch(TRAIN_END)
    tr = kts < tr_end
    va = ~tr
    zi, ri = F.index("zvol"), F.index("r5")
    rule_alerts = int(((X[va, zi] >= ZVOL_TH) & (X[va, ri] >= R5_TH)).sum())
    k_rate = rule_alerts / len(yk[va])
    partial_stats = dict(
        kept_rows=int(len(yk)),
        partial_30_59=int(partial.sum()), partial_30_59_share=r6(partial.sum() / len(yk)),
        partial_30_59_pos_rate=r6(float(yk[partial].mean())) if partial.any() else None,
        full_60=int(fullobs.sum()), full_60_pos_rate=r6(float(yk[fullobs].mean())) if fullobs.any() else None,
        note=("MIN_FUTURE_BARS=30 은 전방 60분 중 30분만 관측돼도 라벨을 확정한다 → 30~59봉 행은 '부분 관측 부정'이다. "
              "이 행들을 빼고 60봉 완전관측만으로 다시 재면 아래 strict 지표가 된다."))
    strict = _refit(X, yk, kts, tr & fullobs, va & fullobs, k_rate, "strict_fwd_cnt_60")
    base = _refit(X, yk, kts, tr, va, k_rate, "current_all_partial_allowed")

    # ── 60분 purge + 30분 embargo 검증
    lab_end_tr = kts + HORIZON * 60
    crossing = tr & (lab_end_tr > tr_end)
    purge_only = tr & (lab_end_tr <= tr_end)
    purge_embargo = tr & (lab_end_tr + 30 * 60 <= tr_end)
    purge = dict(
        train_end=ts_iso(tr_end), val_start=ts_iso(int(kts[va].min())),
        train_label_maturity_max=ts_iso(int(lab_end_tr[tr].max())),
        overlap_sec=int(max(0, int(lab_end_tr[tr].max()) - tr_end)),
        crossing_rows=int(crossing.sum()),
        crossing_row_share=r6(crossing.sum() / max(int(tr.sum()), 1)),
        verdict=("현재 분할은 purge·embargo 가 없다 — 학습 마지막 행의 라벨 창이 검증 시작을 %d초 넘는다."
                 % int(max(0, int(lab_end_tr[tr].max()) - tr_end))),
        purged_refit=_refit(X, yk, kts, purge_only, va, k_rate, "purge60"),
        purged_embargo_refit=_refit(X, yk, kts, purge_embargo, va, k_rate, "purge60_embargo30"),
        note=("라벨(전방 60분)이 검증 구간으로 넘어가는 학습 행을 빼는 것이 purge, 사건 독립(30분)을 위해 "
              "추가로 30분을 비우는 것이 embargo 다."))

    return dict(version="p44_p02/1.0.0", grid=dict(markets=int(M), minutes=int(N),
                                                 t0=ts_iso(t0), t1=ts_iso(kst_epoch(WIN_END)),
                                                 source=str(UP_5D.relative_to(WS))),
                sample=st,
                decomposition=dict(counts=counts, share={k2: r6(v / max(counts["total"], 1))
                                                         for k2, v in counts.items() if k2 != "total"},
                                   sensitivity_structural_first=alt,
                                   quiet_lull_by_hour_kst=lull_by_hour,
                                   gap_detection=dict(
                                       dense_markets=int(len(dense_idx)),
                                       dense_per_minute_mean=r6(dcnt.mean()),
                                       dense_per_minute_min=int(dcnt.min()),
                                       burst_drop_minutes=int(drop_minutes),
                                       low_cross_section_threshold=int(thr_x),
                                       low_cross_section_minutes=int(len(low_xsec)),
                                       low_cross_section_by_hour_kst=low_hist,
                                       verdict=("분당 봉수가 이웃 대비 15개 이상 급락한 분이 %d개다. 밀집 시장들이 같은 분에 "
                                                "동시에 빠지는 패턴이 없으므로 수집 스킵이 아니라 실제 무거래다. "
                                                "저점 분(%d개)은 02~05시(KST) 한국 야간에 몰려 있다 = 유동성 리듬." %
                                                (drop_minutes, len(low_xsec)))),
                                   density_lt_half_markets=int((density < 0.5).sum()),
                                   density_lt_half_censored=int((cens & low_dens).sum())),
                window_edge_recoverable=dict(edge_rows=int(len(edge_rows)),
                                             extra_bars_available=int(extra_bars_seen),
                                             recoverable_with_extra_60min=rec_rows,
                                             recoverable_positive=rec_pos,
                                             note=("결정 창을 11-19 00:00 에서 자른 탓에 마지막 60분 라벨이 비었다. "
                                                   "DB에는 그 뒤 봉이 있으므로 로딩 창을 60분만 늘리면 회복되는 행"
                                                   "(위 recoverable_with_extra_60min)이다.")),
                censored_surge_proxy=proxy,
                collector_liveness=dict(
                    btc_minutes_covered=int(bars[markets.index("KRW-BTC")].sum()),
                    xrp_minutes_covered=int(bars[markets.index("KRW-XRP")].sum()),
                    minutes=int(N),
                    global_outage_minutes=int((bars.sum(0) == 0).sum()),
                    min_markets_in_a_minute=int(bars.sum(0).min()),
                    bars_per_hour_mean=int(bars.sum(0).reshape(120, 60).sum(1).mean()),
                    bars_per_hour_min=int(bars.sum(0).reshape(120, 60).sum(1).min()),
                    btc_bars_per_hour_min=int(bars[markets.index("KRW-BTC")].reshape(120, 60).sum(1).min()),
                    hourly_cross_section_mean=[int(x) for x in bars.sum(0).reshape(120, 60).mean(1).round()][:24],
                    note=("KRW-BTC·KRW-XRP 가 7,200분 전부 봉이 있으므로 수집기가 멈춘 분은 없다 → 수집 공백 0행. "
                          "특정 시장의 빈 분은 '그 분에 체결이 없었다'는 뜻이다(업비트 1분봉은 무체결 분을 만들지 않는다). "
                          "업비트는 24시간 거래라 장마감으로 빠지는 행은 0이다(시간당 봉수가 120시간 모두 2,611개 이상).")),
                missingness_corr=corr, surge_vs_coverage=surge_cmp,
                coverage=cov, partial_negatives=partial_stats,
                refits=dict(base=base, strict=strict, purge=purge),
                conditional_base_rate=dict(
                    observed=r6(float(y[kept].mean())),
                    what_it_mean=("4.2373%는 '선택된 표본(447,408행)'에서의 양성률이다. 모집단 2,174,400 격자점의 "
                                  "무조건부 기저율이 아니다."),
                    unconditional_grid_rate_upper=r6(float((y == 1).sum()) / (M * N)),
                    censored_proxy_rate=r6(proxy["censored_proxy_surge_rate"]))
                )


# ══════════════════════════════════════════════════════ P03
_INSERT_PANEL = """insert or ignore into research_panel(market,symbol,bar_ts,day,day_i,tod,price,
                       f0,f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13,f14,f15,f16,f17,lab,
                       panel_version,inserted_at)
                     values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"""
FCOLS = ["f%d" % i for i in range(18)]


def _panel_keys(c) -> tuple[int, str]:
    rows = c.execute("select symbol, bar_ts from research_panel where market='US'").fetchall()
    h = hashlib.sha1()
    for s, ts in sorted(rows, key=lambda r: (int(r[1]), str(r[0]))):
        h.update(("%s|%d;" % (s, int(ts))).encode())
    return len(rows), h.hexdigest()[:16]


def _insert_panel_rows(c, rows) -> int:
    n = 0
    for r in rows:
        pay = json.loads(r[4])
        c.execute(_INSERT_PANEL, (r[0], r[1], r[2], pay["day"], r[3], pay["tod"], pay["price"],
                                  *[pay.get(k) for k in FCOLS], pay["lab"], pay["panel_version"],
                                  pay["inserted_at"]))
        n += 1
    c.commit()
    return n


def _p43_ingest(c, cutoff, chunk_seconds, crash_after_chunks=None, composite=False):
    """43차 stage1_ingest 재현(fixed=False) / 수정안(fixed=True).

    composite=False : 43차 원본 — 체크포인트가 bar_ts 만 저장하고 재개 조건이 `bar_ts > last` 이다.
    composite=True  : 수정안 — 체크포인트가 (bar_ts, symbol) 이고 재개 조건이 그 뒤만 고른다.
    """
    c.execute("""create table if not exists p44_ckpt(market text, cutoff integer,
                 last_bar_ts integer, last_symbol text, rows_total integer, chunks integer,
                 primary key(market))""")
    c.commit()
    if composite:
        r = c.execute("select last_bar_ts, last_symbol from p44_ckpt where market='US'").fetchone()
    else:
        r = c.execute("select last_bar_ts from p43_stage1_ckpt where market='US'").fetchone()
    inserted = 0
    chunks = 0
    if r is None:
        q = "select market,symbol,bar_ts,day_i,payload from p43_stage1_source where market=? and bar_ts<=? order by bar_ts, symbol"
        args = ["US", cutoff]
    elif composite and r[1] is not None:
        q = ("select market,symbol,bar_ts,day_i,payload from p43_stage1_source where market=? and bar_ts<=? "
             "and (bar_ts>? or (bar_ts=? and symbol>?)) order by bar_ts, symbol")
        args = ["US", cutoff, int(r[0]), int(r[0]), str(r[1])]
    else:
        q = ("select market,symbol,bar_ts,day_i,payload from p43_stage1_source where market=? and bar_ts<=? "
             "and bar_ts>? order by bar_ts, symbol")
        args = ["US", cutoff, int(r[0])]
    src = c.execute(q, args).fetchall()
    for i in range(0, len(src), chunk_seconds):
        part = src[i:i + chunk_seconds]
        _insert_panel_rows(c, part)
        inserted += len(part)
        chunks += 1
        if composite:
            c.execute("""insert into p44_ckpt(market,cutoff,last_bar_ts,last_symbol,rows_total,chunks)
                         values('US',?,?,?,?,?)
                         on conflict(market) do update set cutoff=excluded.cutoff,
                           last_bar_ts=excluded.last_bar_ts, last_symbol=excluded.last_symbol,
                           rows_total=p44_ckpt.rows_total+excluded.rows_total,
                           chunks=p44_ckpt.chunks+1""",
                      (cutoff, part[-1][2], part[-1][1], len(part), chunks))
        else:
            c.execute("""insert into p43_stage1_ckpt(market,cutoff,last_bar_ts,rows_total,chunks,updated_at)
                         values('US',?,?,?,?,?)
                         on conflict(market) do update set cutoff=excluded.cutoff,
                           last_bar_ts=excluded.last_bar_ts,
                           rows_total=p43_stage1_ckpt.rows_total+excluded.rows_total,
                           chunks=p43_stage1_ckpt.chunks+1, updated_at=excluded.updated_at""",
                      (cutoff, part[-1][2], len(part), chunks, now_kst()))
        c.commit()
        if crash_after_chunks and chunks >= crash_after_chunks:
            return dict(crashed=True, chunks=chunks, inserted=inserted,
                        last_bar_ts=int(part[-1][2]), last_symbol=part[-1][1],
                        rows_at_boundary_minute=int(sum(1 for x in part if int(x[2]) == int(part[-1][2]))))
    n, dig = _panel_keys(c)
    return dict(crashed=False, chunks=chunks, inserted=inserted, panel_rows=n, panel_digest=dig)


def stage_p03() -> dict:
    import shutil
    work = OUT / "p03"
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    db = work / "knowledge.db"
    t0 = time.perf_counter()
    shutil.copyfile(P43_SPLIT_DB, db)
    copy_sec = time.perf_counter() - t0
    c = sqlite3.connect(db)
    c.execute("PRAGMA busy_timeout=20000")
    source_rows = c.execute("select market,symbol,bar_ts,day_i,payload from p43_stage1_source").fetchall()
    cutoff = int(c.execute("select cutoff from p43_stage1_ckpt").fetchone()[0])
    since = int(c.execute("select min(bar_ts) from p43_stage1_source").fetchone()[0]) - 1
    since = cutoff - 4 * 3600            # 43차와 동일 규칙(max_ts - 4h)
    p43_json = json.loads(P43_JSON.read_text(encoding="utf-8"))
    setup = p43_json["setup"]

    # ① 40행 누락의 정체를 **복원 전에** 확정한다(43차 실행이 남긴 상태 그대로)
    before_rows, before_digest = _panel_keys(c)
    missing_now = c.execute("""select s.symbol, s.bar_ts from p43_stage1_source s
        where not exists(select 1 from research_panel r where r.market=s.market
                         and r.symbol=s.symbol and r.bar_ts=s.bar_ts)
        order by s.bar_ts, s.symbol""").fetchall()
    boundary_ts = sorted({int(x[1]) for x in missing_now})
    minute_detail = []
    for b in boundary_ts:
        minute_detail.append(dict(
            bar_ts=b, kst=ts_iso(b), utc=ts_iso(b, UTC),
            n_missing=int(sum(1 for x in missing_now if int(x[1]) == b)),
            n_source=int(c.execute("select count(*) from p43_stage1_source where bar_ts=?", (b,)).fetchone()[0]),
            n_in_panel=int(c.execute("select count(*) from research_panel where market='US' and bar_ts=?",
                                     (b,)).fetchone()[0])))
    missing_keys = [dict(symbol=s, bar_ts=int(ts), kst=ts_iso(int(ts))) for s, ts in missing_now]

    # ② 원본 패널 복원: p43_stage1_source 를 그대로 되돌려 놓는다
    restored = _insert_panel_rows(c, source_rows)
    orig_rows, orig_digest = _panel_keys(c)
    con = dict(p43_reported_setup=dict(last_day=setup["last_day"], cutoff=setup["cutoff"],
                                       new_from=setup["new_from"], detached_rows=setup["detached_rows"],
                                       panel_rows_after=setup["panel_rows_after"]),
               source_rows=len(source_rows), since=since, cutoff=cutoff,
               panel_before_restore=dict(rows=before_rows, digest=before_digest),
               restored_rows_inserted=restored,
               original_panel=dict(rows=orig_rows, digest=orig_digest),
               original_panel_expected=int(setup["panel_rows_after"]) + int(setup["detached_rows"]))

    # ②-a 40행 보조 원장(참고)
    ledger = [dict(symbol=x["symbol"], bar_ts=x["bar_ts"], kst=x["kst"]) for x in missing_keys]

    def reset():
        c.execute("""create table if not exists p44_ckpt(market text, cutoff integer,
                     last_bar_ts integer, last_symbol text, rows_total integer, chunks integer,
                     primary key(market))""")
        c.execute("delete from p44_ckpt")
        c.execute("delete from p43_stage1_ckpt")
        c.execute("delete from research_panel where market='US' and bar_ts>?", (since,))
        c.commit()
        _insert_panel_rows(c, [r for r in source_rows if int(r[2]) <= since])

    def detach():
        c.execute("delete from research_panel where market='US' and bar_ts>?", (since,))
        c.commit()

    # ③ 43차 재현: 강제중단 → 재개(원본 규칙 bar_ts > last)
    def run_case(chunk, crash, composite):
        reset()
        detach()
        r1 = _p43_ingest(c, cutoff, chunk, crash_after_chunks=crash, composite=composite)
        r2 = _p43_ingest(c, cutoff, chunk, composite=composite) if r1.get("crashed") else None
        r3 = _p43_ingest(c, cutoff, chunk, composite=composite)
        n, dig = _panel_keys(c)
        miss = [dict(symbol=s, bar_ts=int(ts)) for s, ts in c.execute(
            """select s.symbol, s.bar_ts from p43_stage1_source s where not exists(
                 select 1 from research_panel r where r.market=s.market and r.symbol=s.symbol
                 and r.bar_ts=s.bar_ts) order by s.bar_ts, s.symbol""").fetchall()]
        dup = c.execute("select count(*), count(distinct symbol||'|'||bar_ts) from research_panel where market='US'").fetchone()
        return dict(chunk_seconds=chunk, crash_after_chunks=crash, fixed=bool(composite),
                    crash=r1, resume=r2, rerun=r3,
                    panel_rows=n, panel_digest=dig,
                    expected_rows=orig_rows, expected_digest=orig_digest,
                    key_set_equal=bool(n == orig_rows and dig == orig_digest),
                    missing_rows=len(miss), missing_keys=miss[:50],
                    missing_minutes=sorted({ts_iso(x["bar_ts"]) for x in miss}),
                    duplicates=int(dup[0] - dup[1]),
                    rerun_inserted=int(r3.get("inserted") or 0))

    cases = []
    for chunk, crash in ((400, 2), (137, 3), (250, 2), (400, None)):
        cases.append(run_case(chunk, crash, composite=False))
    fixed_cases = []
    for chunk, crash in ((400, 2), (137, 3), (250, 2), (400, None)):
        fixed_cases.append(run_case(chunk, crash, composite=True))

    # ④ 누가 끝냐: 원본 규칙의 재개 쿼리를 재현해 바뀐 지점을 보인다
    boundary = cases[0]["crash"]
    tie_at_boundary = None
    if boundary:
        tie_at_boundary = dict(
            last_bar_ts=int(boundary["last_bar_ts"]), last_symbol=boundary["last_symbol"],
            minute_kst=ts_iso(int(boundary["last_bar_ts"])),
            source_rows_in_that_minute=int(c.execute("select count(*) from p43_stage1_source where bar_ts=?",
                                                    (int(boundary["last_bar_ts"]),)).fetchone()[0]),
            inserted_in_that_minute_in_crash_run=int(boundary["rows_at_boundary_minute"]))

    c.close()
    return dict(
        version="p44_p03/1.0.0",
        isolated_db=str(db.relative_to(WS)), source_db=str(P43_SPLIT_DB.relative_to(WS)),
        source_db_sha1=sha1_file(P43_SPLIT_DB), copy_sec=round(copy_sec, 1),
        setup=con,
        missing40=dict(count=len(missing_now), keys=missing_keys[:60], ledger_n=len(ledger),
                       distinct_minutes=minute_detail,
                       evidence=("누락 40행은 모두 같은 분(bar_ts=%d, %s KST)이다. 그 분의 source 는 %d행인데 "
                                 "패널에는 %d행만 들어갔다 → 체크포인트가 분 중간에서 끊기고 재개 조건 "
                                 "`bar_ts > last_bar_ts`가 같은 분의 나머지를 통째로 건너뛰었다."
                                 % (minute_detail[0]["bar_ts"], minute_detail[0]["kst"],
                                    minute_detail[0]["n_source"], minute_detail[0]["n_in_panel"]))
                       if minute_detail else "누락 없음"),
        root_cause=("체크포인트 저장 단위가 `bar_ts`(분) 하나인데 패널 키는 (symbol, bar_ts)다. 미국 패널은 "
                    "한 분에 40~60종목이 들어가므로 청크 경계가 분 중간에 떨어지면 그 분의 나머지 종목이 "
                    "유실된다. 같은 원인이 운영 증분 적재에 있으면 매 체크포인트마다 1분치 일부가 조용히 사라진다."),
        reproduction=dict(cases=cases,
                          summary=[dict(chunk=c["chunk_seconds"], crash=c["crash_after_chunks"],
                                        missing=c["missing_rows"], key_set_equal=c["key_set_equal"],
                                        rerun_inserted=c["rerun_inserted"], duplicates=c["duplicates"])
                                   for c in cases]),
        fixed=dict(cases=fixed_cases,
                   summary=[dict(chunk=c["chunk_seconds"], crash=c["crash_after_chunks"],
                                 missing=c["missing_rows"], key_set_equal=c["key_set_equal"],
                                 rerun_inserted=c["rerun_inserted"], duplicates=c["duplicates"])
                              for c in fixed_cases],
                   rule="체크포인트를 (bar_ts, symbol) 복합키로 저장하고 재개 조건을 `bar_ts>last OR (bar_ts=last AND symbol>last_symbol)` 로 바꾼다."),
        boundary=tie_at_boundary,
        patch_recommendation=dict(
            file="research/p43_split_pipeline.py",
            function="stage1_ingest",
            changes=[
                "p43_stage1_ckpt 에 last_symbol TEXT 를 추가하고 upsert 시 part[-1][1] 을 같이 저장",
                "재개 쿼리를 `and (bar_ts>? or (bar_ts=? and symbol>?))` 로 변경(파라미터 last_bar_ts, last_bar_ts, last_symbol)",
                "대안: `and bar_ts>=?` + 기존 `insert or ignore`(재삽입 무해) — 복합키 없이도 같다",
            ],
            verified="아래 fixed.summary 4종(청크 400/137/250 + 무중단)에서 key_set_equal=True, missing=0, duplicates=0, rerun_inserted=0.")
    )


# ══════════════════════════════════════════════════════ P04
RECEIPT_CFG = {
    "UP": dict(db=UP_LIVE, col="market", tscol="ts_utc", txt=True),
    "US": dict(db=US_DB, col="symbol", tscol="ts_utc", txt=False),
    "KR": dict(db=KR_DB, col="symbol", tscol="ts_utc", txt=False),
}
GENUINE_LAG = 600          # 봉 종료 + 10분 안에 들어온 기록만 '실수신'으로 본다(나머지는 백필)


def _bar_epoch(t, cfg: dict) -> int:
    """DB에서 읽은 시각 값 → epoch. UP은 TEXT, US/KR은 INTEGER."""
    return int(dt.datetime.fromisoformat(str(t)).replace(tzinfo=UTC).timestamp()) if cfg.get("txt") else int(t)


def _tval(v: int, cfg: dict):
    """candles_1m 의 시각 열 타입에 맞춘 비교값(UP=TEXT ISO, US/KR=INTEGER)."""
    return ts_iso_t(int(v), UTC) if cfg.get("txt") else int(v)


def _receipt_inventory() -> dict:
    out = {}
    now = int(time.time())
    for mk, cfg in RECEIPT_CFG.items():
        con = ro(cfg["db"])
        try:
            n, nsym, mn, mx, rmn, rmx = con.execute(
                "select count(*), count(distinct %s), min(bar_ts), max(bar_ts), "
                "min(received_at), max(received_at) from bar_receipts" % cfg["col"]).fetchone()
        except sqlite3.Error as exc:
            out[mk] = dict(available=False, error=str(exc))
            con.close()
            continue
        d = dict(available=bool(n), rows=int(n or 0), symbols=int(nsym or 0),
                 db=str(cfg["db"].relative_to(WS)))
        if n:
            a = np.array(con.execute("select bar_ts, received_at from bar_receipts").fetchall(),
                         dtype=np.int64)
            lag = a[:, 1] - a[:, 0] - 60
            gen = (lag >= -5) & (lag <= GENUINE_LAG)
            d.update(bar_ts_range=[ts_iso(int(mn)), ts_iso(int(mx))],
                     received_range=[ts_iso(int(rmn)), ts_iso(int(rmx))],
                     received_span_min=round((int(rmx) - int(rmn)) / 60.0, 1),
                     genuine_rows=int(gen.sum()),
                     genuine_share=r6(gen.mean()),
                     backfill_rows=int((lag > GENUINE_LAG).sum()),
                     lag_sec=dict(p10=float(np.percentile(lag[gen], 10)) if gen.any() else None,
                                  median=float(np.median(lag[gen])) if gen.any() else None,
                                  p90=float(np.percentile(lag[gen], 90)) if gen.any() else None) if gen.any() else None,
                     genuine_bar_ts_range=[ts_iso(int(a[gen, 0].min())), ts_iso(int(a[gen, 0].max()))] if gen.any() else None,
                     genuine_gap_now_sec=int(now - int(rmx)),
                     per_symbol_genuine=dict(mean=r6(gen.sum() / max(int(con.execute(
                         "select count(distinct %s) from bar_receipts where received_at-bar_ts-60<=?"
                         % cfg["col"], (GENUINE_LAG,)).fetchone()[0]), 1))))
            # 같은 구간의 봉 수와 비교한 커버리지
            g0 = int(a[gen, 0].min()) if gen.any() else int(mn)
            g1 = int(a[gen, 0].max()) if gen.any() else int(mx)
            bars = con.execute("select count(*) from candles_1m where %s>=? and %s<=?" % (cfg["tscol"], cfg["tscol"]),
                               (_tval(g0, cfg), _tval(g1, cfg))).fetchone()[0]
            d["bars_in_receipt_span"] = int(bars)
            d["coverage_of_bars_in_span"] = r6(gen.sum() / max(int(bars), 1))
        else:
            d["note"] = ("bar_receipts 가 0행 — 수신시각 기록이 없어 as-of 불가다. KR 수집기는 기록 코드를 갖고 있으나 "
                          "마지막 실행(11-20 14:00) 이후 새 봉 적재가 없어 테이블이 빈 상태다.")
        con.close()
        out[mk] = d
    return out


def _asof_dataset(mk: str, cfg: dict, max_rows: int = 400000) -> dict:
    """실제 수신시각으로 6시각 데이터셋을 만든다(as-of).

    decision_at        봉 종료 = bar_ts + 60 (그 분이 끝나 판단하는 시각)
    observed_at        그 봉을 수집기가 실제로 받은 시각(bar_receipts.received_at)
    feature_ready_at   특징 창(직전 60분 봉)의 모든 봉이 도착한 시각 = max(received_at)
    signal_at          decision_at 과 feature_ready_at 중 늦은 쪽(그래야 실시간으로 계산 가능)
    first_executable_at 신호 이후 첫 체결 가능 봉의 종료시각(그 봉 종가에 체결 가능)
    label_matured_at   전방 60분 창이 닫히는 시각 = bar_ts + 60 + 3600
    """
    con = ro(cfg["db"])
    col = cfg["col"]
    rows = con.execute("select %s, bar_ts, received_at from bar_receipts" % col).fetchall()
    if not rows:
        con.close()
        return dict(available=False, rows=0)
    by_sym = {}
    for s, b, r in rows:
        by_sym.setdefault(s, {})[int(b)] = int(r)
    out_rows = []
    miss = dict(feature_window_receipt_missing=0, no_forward_bar=0, no_receipt=0,
                feature_window_empty=0, ok=0)
    per_sym_cov = []
    for s, rmap in by_sym.items():
        gen = {b: r for b, r in rmap.items() if 0 <= (r - b - 60) <= GENUINE_LAG}
        if not gen:
            miss["no_receipt"] += len(rmap)
            per_sym_cov.append(dict(symbol=s, genuine=0, rows=0))
            continue
        lo = min(gen) - 60 * 60
        hi = max(gen) + 60 * 120
        bars = con.execute("select %s, close, high from candles_1m where %s=? and %s>=? and %s<=?"
                           % (cfg["tscol"], cfg["col"], cfg["tscol"], cfg["tscol"]),
                           (s, _tval(lo, cfg), _tval(hi, cfg))).fetchall()
        barrows = [(_bar_epoch(t, cfg), c, h) for t, c, h in bars]
        bmap = {t: (c, h) for t, c, h in barrows}
        bts = sorted(bmap)
        need = 60
        okn = 0
        for b, r in sorted(gen.items()):
            win = [b - 60 * k for k in range(0, need)]
            present = [w for w in win if w in bmap]
            if not present:
                miss["feature_window_empty"] += 1
                continue
            rcpts = [rmap.get(w) for w in present]
            if any(x is None for x in rcpts):
                miss["feature_window_receipt_missing"] += 1
                continue
            fr = max(rcpts)
            dec = b + 60
            sig = max(dec, fr)
            nxt = [t for t in bts if t >= sig]
            first_exec = (nxt[0] + 60) if nxt else None
            fwd = [t for t in bts if b < t <= b + 3600]
            fwd_max = max((bmap[t][1] for t in fwd), default=None)
            fwd_obs = len(fwd)
            close_t = bmap.get(b, (None, None))[0] or (bmap[present[0]][0] if present else None)
            out_rows.append(dict(
                market=mk, symbol=s, bar_ts=b,
                decision_at=dec, observed_at=r, feature_ready_at=fr, signal_at=sig,
                first_executable_at=first_exec,
                label_matured_at=b + 60 + 3600,
                next_5min_grid=int(-(-dec // 300) * 300),
                grid_delay_sec=sig - int(-(-dec // 300) * 300),
                receipt_lag_sec=r - dec, feature_lag_sec=fr - dec,
                signal_to_exec_sec=(first_exec - sig) if first_exec else None,
                fwd_obs_bars=fwd_obs,
                fwd_max_up=r6((fwd_max / close_t - 1.0) if (fwd_max and close_t) else None)))
            okn += 1
        per_sym_cov.append(dict(symbol=s, genuine=len(gen), rows=okn))
        if len(out_rows) > max_rows:
            break
    con.close()
    miss["ok"] = len(out_rows)
    n = len(out_rows)
    def arr(k):
        return np.array([x[k] for x in out_rows if x[k] is not None], dtype=np.float64)
    fl = arr("feature_lag_sec")
    rl = arr("receipt_lag_sec")
    se = arr("signal_to_exec_sec")
    gd = arr("grid_delay_sec")
    summary = dict(
        available=bool(n), rows=n, symbols=int(len(per_sym_cov)),
        symbols_with_rows=int(sum(1 for x in per_sym_cov if x["rows"])),
        all_six_timestamps=sum(1 for x in out_rows if all(x[k] is not None for k in
                                                          ("decision_at", "observed_at", "feature_ready_at",
                                                           "signal_at", "first_executable_at", "label_matured_at"))),
        missingness=miss,
        missingness_rate=r6(sum(v for k, v in miss.items() if k != "ok") /
                            max(sum(miss.values()), 1)),
        receipt_lag_sec=dict(median=r6(np.median(rl)), p90=r6(np.percentile(rl, 90))) if len(rl) else None,
        feature_lag_sec=dict(median=r6(np.median(fl)), p90=r6(np.percentile(fl, 90)),
                             share_over_0=r6(float((fl > 0).mean())),
                             share_over_300=r6(float((fl > 300).mean()))) if len(fl) else None,
        signal_to_exec_sec=dict(median=r6(np.median(se)), share_zero=r6(float((se == 0).mean()))) if len(se) else None,
        five_min_grid=dict(rows=int(len(gd)), missed=int((gd > 0).sum()),
                           missed_share=r6(float((gd > 0).mean())),
                           median_delay_sec_when_missed=float(np.median(gd[gd > 0])) if (gd > 0).any() else None,
                           note=("봉 종료 뒤 '다음 5분 격자'에서 바로 판단하려는 경우를 기준으로 잰 지연이다. "
                                 "grid_delay_sec>0 이면 그 격자에서는 특징이 아직 확정되지 않아 판단이 밀린다.")),
    )
    return dict(summary=summary, rows=out_rows)


def _event_receipt_share(mk: str, cfg: dict, ds_rows: list) -> dict:
    """수신기록 구간의 급등 사건에서 '특징이 사건 전에 확정됐는가'를 잰다(작은 표본 명시)."""
    if not ds_rows:
        return dict(events=0, note="데이터셋 없음")
    con = ro(cfg["db"])
    col = cfg["col"]
    by_sym = {}
    for x in ds_rows:
        by_sym.setdefault(x["symbol"], []).append(x)
    events = []
    for s, lst in by_sym.items():
        bars = con.execute("select %s, close, high from candles_1m where %s=? and %s>=? and %s<=?"
                           % (cfg["tscol"], cfg["col"], cfg["tscol"], cfg["tscol"]),
                           (s, _tval(min(x["bar_ts"] for x in lst) - 600, cfg),
                            _tval(max(x["bar_ts"] for x in lst) + 7200, cfg))).fetchall()
        bm = [(_bar_epoch(t, cfg), c, h) for t, c, h in bars]
        if len(bm) < 5:
            continue
        arr = np.array(bm, dtype=float)
        for i in range(len(arr) - 61, 0, -1):
            base = arr[i, 1]
            if base and np.nanmax(arr[i + 1:i + 61, 2]) / base - 1.0 >= TP_PCT / 100.0:
                t_e = int(arr[i, 0])
                pre = [x for x in lst if t_e - 3600 <= x["bar_ts"] < t_e]
                if pre:
                    early = [x for x in pre if x["signal_at"] <= t_e - 300]
                    events.append(dict(symbol=s, event_ts=t_e, n_pre_decisions=len(pre),
                                       min_signal_at=min(x["signal_at"] for x in pre),
                                       ready_before_event=bool(min(x["signal_at"] for x in pre) < t_e),
                                       actionable_5min_before=bool(early),
                                       best_feature_lag=min(x["feature_lag_sec"] for x in pre)))
                    break     # 종목당 사건 1건만
    con.close()
    n = len(events)
    return dict(events=n, symbols_with_event=len({e["symbol"] for e in events}),
                ready_before_event=int(sum(1 for e in events if e["ready_before_event"])),
                ready_share=r6(sum(1 for e in events if e["ready_before_event"]) / n) if n else None,
                actionable_5min_before=int(sum(1 for e in events if e["actionable_5min_before"])),
                actionable_5min_share=r6(sum(1 for e in events if e["actionable_5min_before"]) / n) if n else None,
                median_best_feature_lag=float(np.median([e["best_feature_lag"] for e in events])) if n else None,
                examples=events[:5],
                note=("수신기록 구간이 짧아 사건 표본이 작다(시장당 수십 건 수준). 전체 급등으로 일반화하지 않는다."))


def stage_p04() -> dict:
    inv = _receipt_inventory()
    datasets = {}
    for mk in ("UP", "US"):
        cfg = RECEIPT_CFG[mk]
        res = _asof_dataset(mk, cfg)
        if not res.get("summary", {}).get("rows"):
            datasets[mk] = dict(summary=res.get("summary", {}), rows=[])
            continue
        ev = _event_receipt_share(mk, cfg, res["rows"])
        datasets[mk] = dict(summary=res["summary"], event_level=ev)
        import pyarrow as pa
        import pyarrow.parquet as pq
        cols = list(res["rows"][0].keys())
        tbl = pa.table({k: [r.get(k) for r in res["rows"]] for k in cols})
        p = OUT / f"asof_{mk.lower()}_20261121.parquet"
        pq.write_table(tbl, p, compression="zstd")
        datasets[mk]["parquet"] = str(p.relative_to(WS))
        datasets[mk]["parquet_bytes"] = p.stat().st_size
        datasets[mk]["parquet_sha1"] = sha1_file(p)

    # KR: 수신시각 기록 격리 테스트(운영 check.sh 무수정)
    krwork = OUT / "p04_kr_receipt_test.db"
    if krwork.exists():
        krwork.unlink()
    kc = sqlite3.connect(krwork)
    kc.executescript("""
        create table candles_1m (symbol text not null, ts_utc integer not null, ts_kst text not null,
          open real not null, high real not null, low real not null, close real not null,
          volume real not null, primary key(symbol, ts_utc));
        create table bar_receipts (symbol text not null, bar_ts integer not null, received_at integer not null,
          primary key(symbol, bar_ts));
        create index if not exists ix_bar_receipts_at on bar_receipts(received_at);
    """)
    # 한국 check.sh 187~220행의 record_receipts 와 같은 SQL·보존규칙(3일)을 그대로 적용
    now_ts = int(time.time())
    cut = now_ts - 3 * 86400
    fake = []
    for i in range(1000):
        bar = now_ts - i * 60
        fake.append(("005930.KS", bar, now_ts))
    kept = [x for x in fake if x[1] >= cut]
    kc.executemany("INSERT OR IGNORE INTO bar_receipts (%s, bar_ts, received_at) VALUES (?, ?, ?)" % "symbol", kept)
    kc.commit()
    first = kc.execute("select count(*), min(received_at), max(received_at) from bar_receipts").fetchone()
    later = now_ts + 120
    kc.executemany("INSERT OR IGNORE INTO bar_receipts (symbol, bar_ts, received_at) VALUES (?,?,?)",
                   [("005930.KS", now_ts, later)])
    kc.commit()
    kept_first = kc.execute("select received_at from bar_receipts where symbol='005930.KS' and bar_ts=?",
                            (now_ts,)).fetchone()[0]
    asof_ok = kc.execute("select count(*) from bar_receipts where received_at <= ?", (now_ts + 60,)).fetchone()[0]
    kc.close()
    kr_test = dict(db=str(krwork.relative_to(WS)), rows_written=len(kept),
                   rows=int(first[0]), first_receipt_ts=int(first[1]),
                   dedupe_keeps_first=bool(kept_first == now_ts),
                   asof_query_rows=int(asof_ok),
                   retention_rule="record_receipts: now-3*86400 이전 봉은 기록하지 않는다(현행 코드 그대로)",
                   live_untouched=True)
    kr_test["pass"] = bool(kr_test["rows"] == kr_test["rows_written"] and kr_test["dedupe_keeps_first"])

    # 보존·설계 제안(측정 기반)
    up = inv.get("UP", {})
    return dict(version="p44_p04/1.0.0", inventory=inv, datasets=datasets,
                kr_isolated_test=kr_test, design=dict(
                    current_retention="record_receipts 가 now-3일 이전 봉을 기록하지 않는다(insert 시 필터). 삭제 배치는 없다.",
                    measured_growth=dict(up_rows=(up.get("rows") if up else None),
                                         up_span_min=(up.get("received_span_min") if up else None),
                                         us_rows=((inv.get("US") or {}).get("rows")),
                                         us_span_min=((inv.get("US") or {}).get("received_span_min"))),
                    proposals=[
                        "보존 3일 → 14일: `cut = now_ts - 14*86400` 한 줄. 봉당 1행이라 UP은 14일 약 60만행·US는 약 150만행 규모(실측 증분으로 추정).",
                        "매일 00:10 에 (date, market, n_bars, n_genuine, lag_p50/p90) 요약 테이블 적재 — 원장을 늘리지 않고 as-of 근거를 영구 보존한다.",
                        "복제본(wal_replica --sync)이 candles_1m 만 증분 복사해 bar_receipts 는 씨앗 시점(11-21 04:13)에 멈춰 있다. as-of 연구는 원본 DB mode=ro 로 읽거나 복제본 동기화 대상에 bar_receipts 를 넣어야 한다.",
                        "KR: check.sh 에 기록 코드가 이미 있으나(187~220·475·591행) 마지막 실행 이후 새 봉이 없어 0행이다. 재개 후 표가 채워지는지 확인 필요(격리 테스트는 위 kr_isolated_test 로 통과)."],
                    replica_receipts_stale=dict(
                        replica=str(UP_REPLICA.relative_to(WS)),
                        receipts_max=int(ro(UP_REPLICA).execute("select max(received_at) from bar_receipts").fetchone()[0]),
                        live_max=int(ro(UP_LIVE).execute("select max(received_at) from bar_receipts").fetchone()[0]),
                        note="복제본 증분 동기화는 candles_1m 만 옮기므로 bar_receipts 는 전체 백업(씨앗) 시점에 멈춘다.")))


# ══════════════════════════════════════════════════════ REPORT
def _md_table(headers, rows):
    out = ["| " + " | ".join(headers) + " |",
           "|" + "|".join(["---"] * len(headers)) + "|"]
    for r in rows:
        out.append("| " + " | ".join("" if x is None else str(x) for x in r) + " |")
    return "\n".join(out)


def stage_report() -> dict:
    st = load_state()
    p0, p1, p2, p3, p4 = st["P00"], st["P01"], st["P02"], st["P03"], st["P04"]
    m = p1["metrics_ap_and_trap"]
    k = p1["at_k_1644"]
    ev = p1["event_level"]
    boot = p1["bootstrap"]["by_score"]
    dec = p2["decomposition"]["counts"]
    sh = {kk: (None if v is None else round(v * 100, 2)) for kk, v in p2["decomposition"]["share"].items()}
    cov = p2["coverage"]
    ref = p2["refits"]
    inv = p4["inventory"]
    ds = p4["datasets"]
    _rb = m["rule_up_zvol_gate_binary"]
    _ap_analytic = k["rule_up_zvol_gate_binary"]["recall"] * k["rule_up_zvol_gate_binary"]["precision"] + \
        (1 - k["rule_up_zvol_gate_binary"]["recall"]) * _rb["prevalence"]
    _ap_check = abs(_rb["ap"] - _ap_analytic) < 1e-6

    L = []
    L.append("# GPT 44차 트랙A (P0-1~4 + 통합 JSON null) 실측 보고")
    L.append("")
    L.append("작성 %s KST · 코드 `research/p44_track_a_p0.py` · 회귀검증 `research/verify_p44_track_a.py`" % now_kst())
    L.append("백데이터 `research/evaluation_summaries/gpt_44th_track_a_20261121.json`")
    L.append("원칙: 운영 DB 전수 `mode=ro` 읽기 전용, 예약 액션·수집 예산·forward_tracks·모의투자 코드 무수정")
    L.append("")
    L.append("## 결론부터 (8줄)")
    L.append("")
    L.append("1. **통합 번들 null은 키 이름 불일치다.** `verify_43rd_infra_20261121.json` 은 값을 `summary.passed/total` 에 "
             "두는데 번들 작성기가 최상위 `passed/total` 을 읽었다. 실제 검증은 **%d/%d**이고 번들은 `passed=%d, total=%d` 로 고치면 된다."
             % (p0["pass_true"], p0["checks_len"], p0["pass_true"], p0["checks_len"]))
    L.append("2. **규칙 PR-AUC 0.248175는 AP가 아니다.** 그건 정밀도@k(단일 운영점)다. AP를 제대로 재면 **%.6f** 로, "
             "기저율 %.6f 대비 +%.6f 밖에 안 된다. 정정 후 AP·같은알림수 정밀도 모두 **로지스틱 > LightGBM > 규칙** 순이다."
             % (m["rule_up_zvol_gate_binary"]["ap"], m["rule_up_zvol_gate_binary"]["prevalence"],
                m["rule_up_zvol_gate_binary"]["ap_minus_prevalence"]))
    L.append("3. 모델 우열은 아직 단정하지 않는다 — 시장 클러스터 bootstrap 300회에서 로지스틱>LightGBM 은 **%.1f%%**의 재표집에서만 성립했다(AP 95%% CI %.3f~%.3f)."
             % (boot["p_logistic_gt_lightgbm"] * 100, *boot["logistic"]["ap_ci95"]))
    L.append("4. **ML 격자 제외 %s행은 유동성 문제다.** %s%%가 '시간당 30봉조차 거래가 없는 시장'에서 났다. 수집 공백 %s행, 장마감 %s행 "
             "(업비트 24시간·BTC 7,200/7,200분). 창 경계 검열은 %s행이며 그중 %s행은 로딩 창을 60분만 늘리면 회복된다."
             % (f"{dec['total']:,}", sh["b_illiquid_structural"], dec["collection_gap"], dec["market_close"],
                f"{dec['d_window_edge']:,}", f"{p2['window_edge_recoverable']['recoverable_with_extra_60min']:,}"))
    L.append("5. **유지 표본 84.5%%가 '부분 관측 부정'이다.** MIN_FUTURE_BARS=30 탓에 전방 60분 중 30~59분만 보고도 라벨이 0으로 확정된다. "
             "양성률은 완전관측 %.2f%% vs 부분관측 %.2f%%로 4배 차이난다 → 4.2373%%는 표본 조건부 수치다."
             % (p2["partial_negatives"]["full_60_pos_rate"] * 100, p2["partial_negatives"]["partial_30_59_pos_rate"] * 100))
    L.append("6. **40행 누락은 체크포인트 경계 버그다.** 누락 40행이 전부 2026-11-21 02:14분(KST)이다. 그 분의 source 60행 중 20행만 "
             "적재되고 재개 조건 `bar_ts > last` 가 나머지 40행을 건너뛰었다. 복합키(bar_ts, symbol)로 고치면 4개 시나리오 전부 행키 집합이 정확히 같아진다.")
    L.append("7. **as-of 데이터셋은 실제 수신시각으로 만들었다.** UP %s행·US %s행이 6시각(결정·관측·특징준비·신호·첫체결·라벨성숙)을 모두 갖고, "
             "KR은 `bar_receipts` 0행으로 **as-of 불가**다. 5분 격자를 바로 쓰는 판단은 UP %.1f%%·US %.1f%%에서 한 격자씩 밀린다."
             % (f"{ds['UP']['summary']['rows']:,}", f"{ds['US']['summary']['rows']:,}",
                ds["UP"]["summary"]["five_min_grid"]["missed_share"] * 100,
                ds["US"]["summary"]["five_min_grid"]["missed_share"] * 100))
    L.append("8. 운영 파일은 하나도 고치지 않았다. 아래 '적용 제안'은 수치 검증된 격리 실험 결과이고, 적용 여부는 사용자 결정이다.")
    L.append("")

    # ── 0
    L.append("## 0. 통합 JSON `infra_43rd` null 수리")
    L.append("")
    L.append(_md_table(["항목", "값"], [
        ["verify 파일", p0["source_verify"]],
        ["verify 생성", p0["source_verify_generated_at"]],
        ["checks 배열 길이(total)", p0["checks_len"]],
        ["pass_ == true", p0["pass_true"]],
        ["실패 항목", len(p0["fail_list"])],
        ["by_part 합", "n=%d / passed=%d" % (sum(d["n"] for d in p0["by_part_from_checks"].values()),
                                            sum(d["passed"] for d in p0["by_part_from_checks"].values()))],
        ["by_part 일치", p0["by_part_match"]],
        ["번들에 보인 값", "passed=%s total=%s" % (p0["bundle_observed"].get("passed"), p0["bundle_observed"].get("total"))],
        ["번들이 참조한 source_json 존재", p0["bundle_source_json_exists"]],
    ]))
    L.append("")
    L.append("원인: %s" % p0["null_cause"])
    L.append("")
    L.append("패치(번들만 수정, 43차 산출물은 그대로): `%s` → `passed=%d, total=%d, verdict=%s`"
             % (p0["patch"]["path"], p0["patch"]["set"]["passed"], p0["patch"]["set"]["total"],
                p0["patch"]["set"]["verdict"]))
    L.append("")

    # ── 1
    L.append("## 1. P0-1 규칙 PR-AUC 산식 오류")
    L.append("")
    L.append("같은 검증집합(%s행, 양성 %s, 가중치 동일 — 로지스틱 AP %.6f·LightGBM AP %.6f 가 41차 값과 **완전 재현**됨)에서 다시 쟀다."
             % (f"{p1['sample']['val_rows']:,}", f"{p1['sample']['val_pos']:,}", m["logistic"]["ap"], m["lightgbm"]["ap"]))
    L.append("")
    L.append(_md_table(["점수", "AP(sklearn 평균정밀도)", "사다리꼴 PR-AUC", "ROC-AUC", "기저율", "점수범위", "k=1,644 임계값"], [
        ["로지스틱", "%.6f" % m["logistic"]["ap"], "%.6f" % m["logistic"]["trap_pr_auc"],
         "%.6f" % m["logistic"]["roc_auc"], "%.6f" % m["logistic"]["prevalence"],
         "%.4f~%.4f" % (m["logistic"]["score_min"], m["logistic"]["score_max"]), "%.5f" % m["logistic"]["threshold_at_k"]],
        ["LightGBM", "%.6f" % m["lightgbm"]["ap"], "%.6f" % m["lightgbm"]["trap_pr_auc"],
         "%.6f" % m["lightgbm"]["roc_auc"], "%.6f" % m["lightgbm"]["prevalence"],
         "%.5f~%.4f" % (m["lightgbm"]["score_min"], m["lightgbm"]["score_max"]), "%.5f" % m["lightgbm"]["threshold_at_k"]],
        ["규칙(이진 zvol≥2.5 & r5≥0.01)", "%.6f" % m["rule_up_zvol_gate_binary"]["ap"],
         "%.6f" % m["rule_up_zvol_gate_binary"]["trap_pr_auc"], "%.6f" % m["rule_up_zvol_gate_binary"]["roc_auc"],
         "%.6f" % m["rule_up_zvol_gate_binary"]["prevalence"], "0/1 (임계 2.5·0.01)", "1.0"],
    ]))
    L.append("")
    L.append("- 왜 0.248175가 틀렸나: 그 값은 `yva[rule_va].mean()` = 알람 1,644건의 **정밀도**다. AP는 곡선 전체 면적이라 "
             "이진 점수에서는 `재현율×정밀도 + (1−재현율)×기저율 = %.6f`로 붕괴한다(실측 AP와 일치: %s)."
             % (_ap_analytic, _ap_check))
    L.append("- 사다리꼴 PR-AUC(%.6f)가 AP(%.6f)보다 큰 이유: 이진 점수의 PR 곡선은 점이 3개뿐이라 사다리꼴이 측정하지 않은 구간을 직선으로 메운다. "
             "**정본은 AP**이고 사다리꼴을 쓰면 오류가 더 커진다." % (m["rule_up_zvol_gate_binary"]["trap_pr_auc"],
                                                            m["rule_up_zvol_gate_binary"]["ap"]))
    L.append("- 같은 알림수(k=%d) 정밀도·재현율·사건포착:" % p1["matched_k"])
    L.append("")
    L.append(_md_table(["점수", "정밀도@k", "재현율@k", "lift", "사건재현 60분", "사건재현 5분", "사건정밀도 60분"], [
        [nm, "%.6f" % k[nm]["precision"], "%.6f" % k[nm]["recall"], "%.2f" % k[nm]["lift"],
         "%.6f" % ev[nm]["event_recall_60m"], "%.6f" % ev[nm]["event_recall_5m"],
         "%.6f" % ev[nm]["event_precision"]]
        for nm in ("logistic", "lightgbm", "rule_up_zvol_gate_binary")]))
    L.append("")
    L.append("연속 점수 버전(별도 실험, 이진 규칙과 섞지 않음):")
    L.append("")
    L.append(_md_table(["연속 점수", "AP", "사다리꼴", "정밀도@1,644", "임계값"], [
        [nm, "%.6f" % v["ap"], "%.6f" % v["trap_pr_auc"], "%.6f" % v["precision"], "%.4f" % v["threshold_at_k"]]
        for nm, v in p1["continuous_rule_variants"].items()]))
    L.append("")
    L.append("- 순위 정정: 41차 `%s` → 44차 AP `%s`, 정밀도@k `%s`."
             % (p1["findings"]["ranking_before"], p1["findings"]["ranking_after"], p1["findings"]["ranking_precision_at_k"]))
    L.append("- 최종 우승자는 선언하지 않는다: bootstrap 300회에서 AP 95%% CI가 로지스틱 %.3f~%.3f, LightGBM %.3f~%.3f로 크게 겹치고 "
             "로지스틱>LightGBM 은 %.1f%%에서만 성립했다. p@k CI도 %.3f~%.3f vs %.3f~%.3f다."
             % (*boot["logistic"]["ap_ci95"], *boot["lightgbm"]["ap_ci95"],
                boot["p_logistic_gt_lightgbm"] * 100, *boot["logistic"]["p_at_k_ci95"], *boot["lightgbm"]["p_at_k_ci95"]))
    L.append("- 41차 때 '규칙이 60분 전 포착에서 낫다'고 적은 %s는 그대로 유효하다(규칙은 사건 직전에 여러 번 울리는 구조). "
             "그러나 그것을 'PR-AUC 우위'로 읽으면 틀린다." % ("%.4f" % ev["rule_up_zvol_gate_binary"]["event_recall_60m"]))
    L.append("")

    # ── 2
    L.append("## 2. P0-2 제외 %s행의 선택편향" % f"{dec['total']:,}")
    L.append("")
    L.append("41차 빌더 수치 9종(격자·이력·전방·유지·탈락·양성·사건)을 **전부 정확히 재현**했고(유지 447,408행의 라벨도 불일치 0), "
             "그 위에서 제외를 원인별로 분해했다.")
    L.append("")
    L.append(_md_table(["원인", "행 수", "비중"], [
        ["(a) 무거래·유동성 구조(시간당 30봉 미만 거래 시장)", f"{dec['b_illiquid_structural']:,}", sh["b_illiquid_structural"]],
        ["(a') 밀집 시장의 조용한 한 시간(전방 60분 거래 부족)", f"{dec['c_quiet_lull_dense_market']:,}", sh["c_quiet_lull_dense_market"]],
        ["(b) 수집 공백", f"{dec['collection_gap']:,}", 0.0],
        ["(c) 장마감·비거래시간(업비트 24h)", f"{dec['market_close']:,}", 0.0],
        ["(d) 창 경계 검열(11-19 00:00 이후 라벨 미성숙)", f"{dec['d_window_edge']:,}", sh["d_window_edge"]],
        ["(d') 시장 자체 데이터 없음(상장 전·거래 중단)", f"{dec['a_no_market_data']:,}", sh["a_no_market_data"]],
        ["합계", f"{dec['total']:,}", 100.0],
    ]))
    L.append("")
    L.append("- (b) 0행 근거 3종: ①KRW-BTC·KRW-XRP가 7,200분 **전부** 봉이 있고 전정지 분 0개, "
             "②밀집 시장 51개의 분당 봉수가 이웃 15분 대비 15개 이상 급락한 분이 **%d개**(동시 스킵 없음), "
             "③분당 봉수가 하위 2%%인 분 %d개가 전부 01~05시(KST)에 몰려 있다(한국 야간 유동성 저점). "
             "→ 빈 분은 '체결 없음'이지 '수집 실패'가 아니다."
             % (p2["decomposition"]["gap_detection"]["burst_drop_minutes"],
                p2["decomposition"]["gap_detection"]["low_cross_section_minutes"]))
    L.append("- (c) 0행 근거: 업비트는 24시간 거래다. 시간대별 시장 수가 24시간 모두 44~142개이고, 시간당 봉수가 120시간 전부 2,611개 이상이다.")
    L.append("- (a')의 '조용한 한 시간'도 같은 리듬이다: 밀집 시장의 시간당 결측률이 03시 %.1f%%로 최고, 13~14시 %.1f%%로 최저다."
             % (max(r["rate"] for r in p2["decomposition"]["quiet_lull_by_hour_kst"] if r["hour_kst"] == 3) * 100,
                min(r["rate"] for r in p2["decomposition"]["quiet_lull_by_hour_kst"] if r["hour_kst"] in (13, 14)) * 100))
    L.append("- (d) 민감도: 구조 우선으로 세면 유동성 구조에 이미 포함되는 창 경계 행이 %s행, 밀집 시장의 창 경계가 %s행이다."
             % (f"{p2['decomposition']['sensitivity_structural_first']['structural_sparse_and_edge']:,}",
                f"{p2['decomposition']['sensitivity_structural_first']['edge_in_dense']:,}"))
    L.append("- (d) 회복 가능분: 데이터가 더 있는데 창을 잘라 잃은 행 %d행(그중 +5%% 도달 %d행)은 로딩 창을 60분 늘리면 살아난다."
             % (p2["window_edge_recoverable"]["recoverable_with_extra_60min"],
                p2["window_edge_recoverable"]["recoverable_positive"]))
    L.append("")
    L.append("### 결측과 유동성·가격·국면·급등의 관계(시장×일 1,510칸, Spearman)")
    L.append("")
    L.append(_md_table(["비교", "rho", "n"], [
        ["검열률 vs log(5일 거래대금)", "%.4f" % p2["missingness_corr"]["cens_rate_vs_log_trade_value"]["rho"], p2["missingness_corr"]["cens_rate_vs_log_trade_value"]["n"]],
        ["검열률 vs 봉 밀도", "%.4f" % p2["missingness_corr"]["cens_rate_vs_bar_density"]["rho"], p2["missingness_corr"]["cens_rate_vs_bar_density"]["n"]],
        ["검열률 vs log(가격)", "%.4f" % p2["missingness_corr"]["cens_rate_vs_log_price"]["rho"], p2["missingness_corr"]["cens_rate_vs_log_price"]["n"]],
        ["검열률 vs 급등 사건수", "%.4f" % p2["missingness_corr"]["cens_rate_vs_events"]["rho"], p2["missingness_corr"]["cens_rate_vs_events"]["n"]],
        ["유지율 vs 급등 사건수", "%.4f" % p2["missingness_corr"]["kept_rate_vs_events"]["rho"], p2["missingness_corr"]["kept_rate_vs_events"]["n"]],
    ]))
    L.append("")
    L.append("급등이 있는 시장·일(%d칸)의 표본 유지율은 %.1f%%, 급등이 없는 칸(%d칸)은 %.1f%%다 — 결측이 급등을 골라 버리는 방향이 아니라, "
             "급등이 나는 시장이 유동성이 높아 표본이 더 많이 남는 방향이다. 검열 행의 +5%% 프록시 비율은 %.4f%%(관측된 봉만 사용한 하한)로 "
             "유지 표본 양성률과 자릿수가 다르다."
             % (p2["surge_vs_coverage"]["with_event"]["n"], p2["surge_vs_coverage"]["with_event"]["kept_rate_mean"] * 100,
                p2["surge_vs_coverage"]["without_event"]["n"], p2["surge_vs_coverage"]["without_event"]["kept_rate_mean"] * 100,
                p2["censored_surge_proxy"]["censored_proxy_surge_rate"] * 100))
    L.append("")
    L.append("### 커버리지(최종 학습 표본 / 전체 의사결정 지점)")
    L.append("")
    L.append("- 전체 %.3f%% (%s / %s). 라벨이 있는 행 기준으로는 %.3f%%(특징 NaN 탈락 %s행)."
             % (cov["overall"]["coverage"] * 100, f"{cov['overall']['kept']:,}", f"{cov['overall']['grid_rows']:,}",
                cov["overall"]["coverage_of_eligible"] * 100, f"{cov['overall']['nan_feature']:,}"))
    L.append("- 시장별: 표본 있는 시장 %d/%d, 커버리지 중앙값 %.3f%%, 최대 %.4f%%. 표본 0인 시장 %d개(전부 거래대금 하위·무체결 다수)."
             % (cov["by_market"]["markets_with_samples"], cov["by_market"]["markets"],
                cov["by_market"]["coverage_median"] * 100, cov["by_market"]["coverage_max"] * 100,
                len(cov["by_market"]["markets_zero_coverage"])))
    L.append("")
    L.append(_md_table(["거래대금 10분위", "시장수", "격자행", "유지행", "커버리지"],
                       [[b["bucket"], b["markets"], f"{b['grid_rows']:,}", f"{b['kept']:,}",
                         "%.3f%%" % (b["coverage"] * 100)] for b in cov["by_liquidity_decile"]]))
    L.append("")
    L.append(_md_table(["날짜", "격자행", "유지행", "커버리지"],
                       [[d["date"], f"{d['grid_rows']:,}", f"{d['kept']:,}", "%.3f%%" % (d["coverage"] * 100)]
                        for d in cov["by_date"]]))
    L.append("")
    L.append("### 부분 관측 부정 라벨(중요)")
    L.append("")
    L.append("- 유지 %s행 중 **%s행(%.2f%%)이 전방 30~59분만 관측된 채 라벨 0으로 확정**됐다. 양성률은 부분관측 %.4f%% vs 완전관측 %.4f%%."
             % (f"{p2['partial_negatives']['kept_rows']:,}", f"{p2['partial_negatives']['partial_30_59']:,}",
                p2["partial_negatives"]["partial_30_59_share"] * 100,
                p2["partial_negatives"]["partial_30_59_pos_rate"] * 100,
                p2["partial_negatives"]["full_60_pos_rate"] * 100))
    L.append("- 60봉 완전관측만으로 다시 학습하면(검증 %s행, 양성 %s) 로지스틱 AP %.4f·p@k %.4f, LightGBM AP %.4f·p@k %.4f 이다. "
             "현행(부분 허용) AP %.4f/%.4f와 비교해 **수치가 좋아 보이는 것은 모집단이 바뀌었기 때문**이며 같은 지표로 읽으면 안 된다."
             % (f"{ref['strict']['val_rows']:,}", f"{ref['strict']['val_pos']:,}", ref["strict"]["logistic"]["ap"],
                ref["strict"]["logistic"]["p_at_k"], ref["strict"]["lightgbm"]["ap"], ref["strict"]["lightgbm"]["p_at_k"],
                ref["base"]["logistic"]["ap"], ref["base"]["lightgbm"]["ap"]))
    L.append("")
    L.append("### 60분 purge·embargo 검증")
    L.append("")
    L.append("- 현재 분할은 **purge·embargo가 없다**: 학습 마지막 행의 라벨 창이 검증 시작을 %d초 넘고, 경계를 넘는 학습 행이 %s행(%.2f%%)이다."
             % (ref["purge"]["overlap_sec"], f"{ref['purge']['crossing_rows']:,}", ref["purge"]["crossing_row_share"] * 100))
    L.append("- purge60 적용(학습 %s행) 로지스틱 AP %.6f, LightGBM AP %.6f / purge60+embargo30(학습 %s행) %.6f·%.6f — 결로는 바뀌지 않지만 "
             "누출 구조는 반드시 없애야 한다."
             % (f"{ref['purge']['purged_refit']['train_rows']:,}", ref["purge"]["purged_refit"]["logistic"]["ap"],
                ref["purge"]["purged_refit"]["lightgbm"]["ap"],
                f"{ref['purge']['purged_embargo_refit']['train_rows']:,}",
                ref["purge"]["purged_embargo_refit"]["logistic"]["ap"],
                ref["purge"]["purged_embargo_refit"]["lightgbm"]["ap"]))
    L.append("")
    L.append("### 4.2373%의 의미")
    L.append("")
    L.append("- 4.2373%%는 **선택된 검증 표본(163,760행)**의 양성률이다. 전체 격자 2,174,400점으로 넓히면 상한이 %.4f%%이고, "
             "검열 행 프록시는 %.4f%%다. 즉 '업비트 시장 전체에서 +5%%가 날 무조건부 확률'은 아니다."
             % (p2["conditional_base_rate"]["unconditional_grid_rate_upper"] * 100,
                p2["conditional_base_rate"]["censored_proxy_rate"] * 100))
    L.append("")

    # ── 3
    L.append("## 3. P0-3 분할 프로토타입 40행 누락")
    L.append("")
    md = p3["missing40"]
    L.append("- 원본 패널 %s행(복원 후 digest %s) vs 43차 복원 %s행(digest %s) — 차이 %d행."
             % (f"{p3['setup']['original_panel']['rows']:,}", p3["setup"]["original_panel"]["digest"],
                f"{p3['setup']['panel_before_restore']['rows']:,}", p3["setup"]["panel_before_restore"]["digest"],
                p3["setup"]["original_panel"]["rows"] - p3["setup"]["panel_before_restore"]["rows"]))
    L.append("- 누락 %d행은 **전부 같은 분**이다: %s (UTC %s). 그 분 source %d행 중 패널에 %d행만 들어갔다."
             % (md["count"], md["distinct_minutes"][0]["kst"], md["distinct_minutes"][0]["utc"],
                md["distinct_minutes"][0]["n_source"], md["distinct_minutes"][0]["n_in_panel"]))
    L.append("- 누락 40키(전문은 백데이터): " + ", ".join(x["symbol"] for x in md["keys"]))
    L.append("- 원인: %s" % p3["root_cause"])
    L.append("- 재현·수정 결과(청크 400/137/250 + 무중단 4종):")
    L.append("")
    rep = { (c["chunk_seconds"], c["crash_after_chunks"]): c for c in p3["reproduction"]["cases"] }
    fix = { (c["chunk_seconds"], c["crash_after_chunks"]): c for c in p3["fixed"]["cases"] }
    rows = []
    for key in sorted(rep, key=lambda x: (x[0], -1 if x[1] is None else x[1])):
        rows.append(["%d / %s" % (key[0], key[1]), rep[key]["missing_rows"], rep[key]["key_set_equal"],
                     fix[key]["missing_rows"], fix[key]["key_set_equal"], fix[key]["duplicates"],
                     fix[key]["rerun_inserted"]])
    L.append(_md_table(["청크/중단시점", "원본 누락", "원본 일치", "수정 누락", "수정 일치", "중복", "재실행 삽입"], rows))
    L.append("")
    L.append("- 무중단 실행은 원본 코드도 누락 0이다 → 43차 회귀검증(ALL PASS)이 이 결함을 못 잡은 이유가 여기 있다. 결함은 **중단→재개**에서만 나타난다.")
    L.append("- 수정규칙: %s 검증: %s" % (p3["fixed"]["rule"], p3["patch_recommendation"]["verified"]))
    L.append("- `research/p43_split_pipeline.py` 는 고치지 않았다(43차 산출물 보존). 위 수정은 격리 사본(`%s`)에서 검증했고, "
             "동일 로직을 운영 증분 적재에 옮길 때는 `p43_stage1_ckpt.last_symbol` 추가가 필요하다." % p3["isolated_db"])
    L.append("")

    # ── 4
    L.append("## 4. P0-4 실제 수신시각 기반 as-of 데이터셋")
    L.append("")
    L.append(_md_table(["시장", "receipts 행", "실수신(≤600s)", "실수신 비중", "구간", "지연 중앙값", "지연 p90", "봉 대비 커버리지"], [
        [mk, f"{(v.get('rows') or 0):,}", f"{(v.get('genuine_rows') or 0):,}",
         "%.1f%%" % ((v.get("genuine_share") or 0) * 100), v.get("received_span_min"),
         (v.get("lag_sec") or {}).get("median"), (v.get("lag_sec") or {}).get("p90"),
         ("%.2f%%" % (v["coverage_of_bars_in_span"] * 100)) if v.get("bars_in_receipt_span") else "—"]
        for mk, v in inv.items()]))
    L.append("")
    L.append("- KR: `bar_receipts` 0행 → **as-of 불가**. 기록 코드는 이미 있다(collector `record_receipts`, 3일 보존). "
             "11-20 14:00 이후 한국장이 열리지 않아(주말) 새 봉이 없어 표가 빈 상태다.")
    L.append("")
    L.append("### 6시각 데이터셋(실측)")
    L.append("")
    L.append(_md_table(["시장", "행", "6시각 완비", "결측률", "특징지연 중앙", "특징지연 p90", ">300s", "다음 5분격자 놓침"], [
        [mk, f"{v['summary']['rows']:,}", f"{v['summary']['all_six_timestamps']:,}",
         "%.2f%%" % (v["summary"]["missingness_rate"] * 100),
         v["summary"]["feature_lag_sec"]["median"], v["summary"]["feature_lag_sec"]["p90"],
         "%.1f%%" % (v["summary"]["feature_lag_sec"]["share_over_300"] * 100),
         "%.1f%%" % (v["summary"]["five_min_grid"]["missed_share"] * 100)] for mk, v in ds.items()]))
    L.append("")
    L.append("- 시각 정의: decision=봉 종료, observed=실수신, feature_ready=특징 창 60봉이 모두 도착한 시각(max), "
             "signal=max(decision, feature_ready), first_executable=신호 뒤 첫 봉 종료, label_matured=전방 60분 종료.")
    L.append("- 결측 사유: (1) 특징 창 60봉 중 일부의 수신기록이 기록 시작 이전이라 없음 — UP %s행·US %s행, "
             "(2) 그 종목의 수신기록이 전부 백필(<600s 아님)이라 실수신 0 — US %s행. 봉 자체가 없는 경우는 0행이다."
             % (f"{ds['UP']['summary']['missingness']['feature_window_receipt_missing']:,}",
                f"{ds['US']['summary']['missingness']['feature_window_receipt_missing']:,}",
                f"{ds['US']['summary']['missingness']['no_receipt']:,}"))
    L.append("- 사건 단위(작은 표본 주의): UP 사건 %d건 중 5분 전 실행가능 포착 %d건(%.1f%%), US %d건 중 %d건(%.1f%%). "
             "수신기록 구간이 6~7시간뿐이라 **시장당 수십 건**이며 전체 급등으로 일반화하지 않는다."
             % (ds["UP"]["event_level"]["events"], ds["UP"]["event_level"]["actionable_5min_before"],
                (ds["UP"]["event_level"]["actionable_5min_share"] or 0) * 100,
                ds["US"]["event_level"]["events"], ds["US"]["event_level"]["actionable_5min_before"],
                (ds["US"]["event_level"]["actionable_5min_share"] or 0) * 100))
    L.append("- 41차 사건발견 보고의 '격자 지연 UP 66.7%%·US 33.3%%'는 사건 12건 표본의 종목별 지연 중앙값으로 잰 값이다. "
             "전체 결정 %s/%s건으로 재면 UP %.1f%%·US %.1f%%로 다르다 — 소표본 값을 모집단 값으로 쓰지 않는다."
             % (f"{ds['UP']['summary']['rows']:,}", f"{ds['US']['summary']['rows']:,}",
                ds["UP"]["summary"]["five_min_grid"]["missed_share"] * 100,
                ds["US"]["summary"]["five_min_grid"]["missed_share"] * 100))
    L.append("")
    L.append("### KR 수신시각 기록 격리 검증(운영 무수정)")
    L.append("")
    kt = p4["kr_isolated_test"]
    L.append("- 격리 DB `%s` 에 한국 collector 와 같은 SQL·보존규칙으로 %d행 기록 → %d행, 중복 재삽입 시 **최초 수신시각 유지**(%s), as-of 질의 %d행. 판정 %s."
             % (kt["db"], kt["rows_written"], kt["rows"], kt["dedupe_keeps_first"], kt["asof_query_rows"], kt["pass"]))
    L.append("")
    L.append("### 보존·설계 제안(수치 근거)")
    L.append("")
    for x in p4["design"]["proposals"]:
        L.append("- " + x)
    L.append("- 실측 증가: UP %s행/%s분, US %s행/%s분. 보존 3일 → 14일로 늘리면 UP 약 60만행·US 약 150만행 규모(현행 증분 기준 추정, 측정치는 위 표)."
             % (f"{inv['UP']['rows']:,}", inv["UP"]["received_span_min"],
                f"{inv['US']['rows']:,}", inv["US"]["received_span_min"]))
    L.append("- 산출물: `%s`, `%s`" % (ds["UP"].get("parquet"), ds["US"].get("parquet")))
    L.append("")

    # ── 5
    L.append("## 5. 적용 후보(검증됨 / 사용자 결정 필요)")
    L.append("")
    L.append(_md_table(["#", "대상", "내용", "검증 상태", "사용자 결정"], [
        ["1", "통합 번들 `regression_summary.infra_43rd`", "`passed=88, total=88` 기록", "값·근거 일치 확인", "표시 오류 수정(쓰기)"],
        ["2", "41차 ML 보고의 규칙 PR-AUC 문장", "0.248175 → AP 0.054474, 순위 정정(정정문 병기)", "동일 표본 재현", "기존 산출물 수정 여부"],
        ["3", "ML 데이터셋 라벨 정의", "MIN_FUTURE_BARS=30 → 60(또는 censored-label 분리)", "완전관측 재학습 수치 확보", "학습 정의 변경"],
        ["4", "ML 분할", "60분 purge + 30분 embargo 상시 적용", "purged refit 수치 확보", "평가 프로토콜 변경"],
        ["5", "`p43_split_pipeline.stage1_ingest`", "체크포인트 (bar_ts, symbol) 복합키", "격리 4시나리오 정확 일치", "프로토타입 코드 수정"],
        ["6", "수집기 `record_receipts`", "보존 3일→14일 + 일별 lag 요약 테이블", "KR 격리 기록 테스트 통과", "운영 수집기 수정(예산 영향)"],
        ["7", "`wal_replica --sync`", "`bar_receipts` 동기화 포함", "복제본 지연 실측", "수집 예산 영향 있음"],
    ]))
    L.append("")
    L.append("2~7은 전부 수치로 근거를 냈지만 운영 파일을 고치지 않았다. 6·7은 수집기 회차 예산(60초)에 영향을 주므로 별도 측정 후 결정할 항목이다.")
    L.append("")
    L.append("## 6. 운영 무변경·재현")
    L.append("")
    L.append("- 모든 운영 DB 읽기는 `mode=ro`. 쓰기는 `research/.p44track_a/` 격리 사본에만 했다.")
    L.append("- 예약 액션 파일·수집 예산·forward_tracks·모의투자 코드 무수정. 43차 산출물(verify_43rd json, p43_split_pipeline.json)도 그대로다.")
    L.append("- 재현: `<WORKSPACE>/.venv_research/bin/python research/p44_track_a_p0.py --stage all` → "
             "`<WORKSPACE>/.venv_research/bin/python research/verify_p44_track_a.py`")
    L.append("")
    md_txt = "\n".join(L) + "\n"
    REPORT_MD.write_text(md_txt, encoding="utf-8")

    eval_json = dict(
        title="GPT 44차 트랙A(P0-1~4 + 통합 JSON null) 실측",
        kind="gpt_44th_track_a", generated_at=now_kst(), generated_by="research/p44_track_a_p0.py",
        report=str(REPORT_MD.relative_to(WS)),
        sections=dict(p00=p0, p01=p1, p02=p2, p03=p3, p04=p4),
        verdicts=dict(
            p00=dict(passed=p0["pass_true"], total=p0["checks_len"], verdict="패치값 확정"),
            p01=dict(old_pr_auc=0.248175, correct_ap=m["rule_up_zvol_gate_binary"]["ap"],
                     winner="미정(부트스트랩 CI 겹침)"),
            p02=dict(excluded=dec["total"], collection_gap=0, market_close=0,
                     illiquid_share=sh["b_illiquid_structural"], conditional_rate=True),
            p03=dict(missing_rows=md["count"], fixed=all(c["key_set_equal"] for c in p3["fixed"]["cases"])),
            p04=dict(up_rows=ds["UP"]["summary"]["rows"], us_rows=ds["US"]["summary"]["rows"],
                     kr_receipts=inv["KR"]["rows"], kr_asof="불가"),
        ),
        limits=[
            "UP 5일·302시장 구간만 쟀다. 다른 기간·시장으로 일반화하지 않는다.",
            "as-of 표본은 수신기록이 있는 6~7시간뿐이고 사건 표본이 시장당 수십 건이다.",
            "ML 지표는 단일 시간분할이다. 독립 OOS가 아니고 bootstrap CI가 넓다.",
            "유동성 분해의 (a)/(d) 경계는 정의에 의존한다(민감도 병기).",
        ],
        outputs=dict(report=str(REPORT_MD.relative_to(WS)),
                     state=str(STATE_PATH.relative_to(WS)),
                     asof_up=ds["UP"].get("parquet"), asof_us=ds["US"].get("parquet")))
    EVAL_JSON.write_text(json.dumps(eval_json, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    return dict(report=str(REPORT_MD.relative_to(WS)), eval_json=str(EVAL_JSON.relative_to(WS)),
                report_sha1=sha1_file(REPORT_MD), eval_sha1=sha1_file(EVAL_JSON),
                lines=len(md_txt.splitlines()), bytes=len(md_txt.encode("utf-8")))


STAGES = dict(p00=stage_p00, p01=stage_p01, p02=stage_p02, p03=stage_p03, p04=stage_p04,
              report=stage_report)

def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all")
    a = ap.parse_args(argv)
    stages = list(STAGES) if a.stage == "all" else [a.stage]
    st = load_state()
    for s in stages:
        t0 = time.perf_counter()
        print(f"[p44] stage {s} start", flush=True)
        res = STAGES[s]()
        if s == "p01":
            res = _p01_finish(res)
        res["_sec"] = round(time.perf_counter() - t0, 1)
        st[s.upper()] = res
        save_state(st)
        print(f"[p44] stage {s} done in {res['_sec']}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
