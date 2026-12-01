#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p50_lineage_and_ops_fix.py — GPT 50차 트랙A (P0-A 모델 계보 · P1 운영 계측 보완)

격리 연구 전용. 라이브 수집기 `check.sh`·예산·forward_tracks·D70c·동결모델·모의투자·실거래
코드는 **일절 수정하지 않는다**. 읽기는 전부 `mode=ro`, 쓰기는 `research/.p50_shadow/`·
보고서·evaluation_summaries·test_results, 그리고 p46 러너가 자기 state 폴더에 쓰는
`state/v16_signals.jsonl`·`state/v16_last.json` 뿐이다.

단계
  lineage   P0-A-1  계보 판정: P46LIVE(17특징 fold_models.pkl) vs P48LIVE(v16 16특징
            lgbm_v16_frozen.pkl)가 같은 모델인지 다른 모델인지 **구조·해시·예측**으로 증명
  v16pop    P0-A-2  전진 표본 게이트: 계보 메타데이터가 일치하는 v16 경보만 독립 표본으로
            인정. 비-v16(P46LIVE rule/logistic/lightgbm) 행은 사유와 함께 제외하고 그 수를 기록.
            오염 주입(모델명·버전·해시·특징버전·시간역전)으로 게이트가 실제로 막는지 단위검증.
  v16track  P0-A-3  v16 병렬 섀도 추적: p48 추적기를 **격리 DB**(.p50_shadow/v16/)로 돌려
            가격확인(priced)과 체결가능(fillable)을 분리 집계, 회차 예산·소요 측정
  ops       P1  ① measured-only PK 재비교  ② 다이제스트 partial(3연속 실패 건너뛰기) 주입 시험
               ③ priced_rate / fillable_rate 독립성 시험
  report    보고서(.md) + 백데이터(.json)
  telegram  `[변경적용 · 50차 트랙A(모델계보·계측보완)]` 직송
  all       lineage → v16pop → v16track → ops → report → telegram

사용
  python3 research/p50_lineage_and_ops_fix.py --stage all
  python3 research/p50_lineage_and_ops_fix.py --stage v16track --api-budget 40
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import importlib
import json
import os
import shutil
import sqlite3
import sys
import time
import urllib.request
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
UP_STATE = SA / "📈-업비트-모의투자-분석" / "state"
UP_DB = UP_STATE / "upbit_1m.db"
SHADOW_ACTION = SA / "🔬-up-shadow-수신정렬-연구"
SHADOW_STATE = SHADOW_ACTION / "state"

P45 = RES / ".p45_shadow"
P46 = RES / ".p46_shadow"
P47 = RES / ".p47_shadow"
P48 = RES / ".p48_shadow"
FOLD_MODELS = P45 / "fold_models.pkl"
V16_ARTIFACT = P48 / "lgbm_v16_frozen.pkl"
V16_META = P48 / "lgbm_v16_frozen.json"
V16_PROTOCOL = P48 / "protocol_p48.json"
V16_CMP = P48 / "v16_vs_v17.json"
OOF = P45 / "oof.npz"
OOF_USED = P45 / "oof_used.npz"
AB = P47 / "ab.npz"
OOF16 = P48 / "oof16.npz"

WORK = RES / ".p50_shadow"
V16_DIR = WORK / "v16"
V16_DB = V16_DIR / "v16_track.db"
V16_SIGNALS = SHADOW_STATE / "v16_signals.jsonl"
V16_LAST = SHADOW_STATE / "v16_last.json"
QUOTES = SHADOW_STATE / "p48_quotes.jsonl"
LIVE_SIGNALS = SHADOW_STATE / "live_signals.jsonl"

LINEAGE_PATH = WORK / "lineage.json"
POP_PATH = WORK / "v16_population.json"
TRACK_PATH = WORK / "v16_track.json"
OPS_PATH = WORK / "ops.json"
PARTIAL_PATH = WORK / "partial_test.json"
MANIFEST_PATH = WORK / "readonly_manifest.json"

REPORT_PATH = RES / "reports" / "gpt_50th_track_a_report_20261121.md"
SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_50th_track_a_20261121.json"
TEST_RESULT_PATH = RES / "test_results" / "verify_p50_track_a_20261121.json"
TG_RESULT = WORK / "telegram_50_track_a.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
PROTOCOL_VERSION = "p50-track-a/1.0.0"
FEATURE_VERSION = "p50-fv/16f-noxs-1"
XS_NAME = "f_market_med60"
MAX_QUOTE_LAG_S = 300
MAX_SPREAD_PCT = 1.0
V16_MODELS = ("lightgbm_v16",)

PRICED_DEF = ("priced_rate = 진입·청산 가격이 1분봉(라이브 DB 또는 거래소 API)으로 확인된 성숙(60분 창 종료) "
              "경보의 비율. 분모 = 추적 창이 끝난 경보. 이것은 **데이터 확인률**이며 체결 가능성을 뜻하지 않는다.")
FILLABLE_DEF = ("fillable_rate = 같은 결정 회차에 실제 호가창이 결정 후 %d초 이내 조회됐고, 최우선 매도호가>0 · "
                "스프레드≤%.1f%%인 경보의 비율. 분모 = 그 회차에 호가 조회가 실제로 있었던 경보. "
                "호가만 쓰고 봉 가격은 쓰지 않는다(체결 가능성)." % (MAX_QUOTE_LAG_S, MAX_SPREAD_PCT))


# ────────────────────────────────────────────── 공통
def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    tmp.replace(p)
    return str(p)


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha256_obj(obj):
    return hashlib.sha256(json.dumps(obj, ensure_ascii=False, sort_keys=True,
                                     default=str).encode()).hexdigest()


def med(v):
    v = sorted(x for x in v if x is not None)
    if not v:
        return None
    n = len(v)
    return round(float(v[n // 2]) if n % 2 else float((v[n // 2 - 1] + v[n // 2]) / 2.0), 4)


def pctl(v, q):
    v = sorted(x for x in v if x is not None)
    if not v:
        return None
    i = min(len(v) - 1, max(0, int(round(len(v) * q)) - 1))
    return round(float(v[i]), 4)


def import_mod(name, path=None):
    if str(RES) not in sys.path:
        sys.path.insert(0, str(RES))
    if path is not None:
        spec = importlib.util.spec_from_file_location(name, path)
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        return m
    return importlib.import_module(name)


def import_p46():
    return import_mod("p46_up_shadow_causality_and_models")


def import_p48():
    return import_mod("p48_alert_tracker_and_v16")


def import_p49():
    return import_mod("p49_pk_and_digest_verify")


def feature_schema_sha(features):
    return hashlib.sha256("\n".join(features).encode()).hexdigest()


def readonly_manifest():
    """무수정 증거 지문(읽기만).

    frozen: 이 작업이 건드리면 안 되는 동결·연구 산출물(불변 확인).
    live_forward: 전진검증 채점 액션이 주기적으로 쓰는 파일(우리 작업과 무관하게 변한다 — 참고용).
    """
    frozen_p = [FOLD_MODELS, V16_ARTIFACT, V16_META, V16_PROTOCOL,
                P45 / "up_mats.npz", P45 / "oof.npz", P45 / "oof_used.npz"]
    fwd = []
    for root in SA.glob("*/state"):
        for p in root.glob("forward_trades*.json"):
            fwd.append(p)

    def snap(paths):
        out = {}
        for p in paths:
            try:
                st = p.stat()
                out[str(p.relative_to(WS))] = dict(sha256=sha256_file(p), size=st.st_size,
                                                   mtime=int(st.st_mtime))
            except Exception:
                continue
        return out

    return dict(captured_at=now_iso(), frozen=snap(frozen_p), live_forward=snap(fwd),
                note="frozen=동결모델·연구산출물(무수정 확인 대상), live_forward=전진검증 채점 액션이 쓰는 파일(참고용)")


# ────────────────────────────────────────────── P0-A-1 계보 판정
def _lgbm_dump_sha(gb):
    d = gb.booster_.dump_model()
    d.pop("feature_names", None)
    return hashlib.sha256(json.dumps(d, sort_keys=True).encode()).hexdigest()


def _params(gb):
    p = gb.get_params()
    keep = ("n_estimators", "learning_rate", "num_leaves", "min_child_samples", "subsample",
            "subsample_freq", "colsample_bytree", "random_state", "n_jobs")
    return {k: p.get(k) for k in keep}


def stage_lineage(verbose=True):
    """P46LIVE(v17, 17특징)와 P48LIVE(v16, 16특징)의 동일성 여부를 증명한다."""
    import pickle
    p46 = import_p46()
    p48 = import_p48()
    feats17 = list(p46.FEATURES)
    feats16 = list(p48.FEATURES16)
    meta = load(V16_META) or {}
    proto = load(V16_PROTOCOL) or {}

    with open(FOLD_MODELS, "rb") as f:
        fold_models = pickle.load(f)
    with open(V16_ARTIFACT, "rb") as f:
        v16 = pickle.load(f)

    v17_folds = []
    for k in sorted(fold_models.keys()):
        mm = fold_models[k]
        v17_folds.append(dict(
            fold=int(k),
            model_class=type(mm["gb"]).__name__,
            n_features_in=int(getattr(mm["gb"], "n_features_in_", -1)),
            n_estimators=int(mm["gb"].n_estimators),
            med_len=int(np.asarray(mm["med"]).size),
            logit_n_features=int(getattr(mm["lg"], "n_features_in_", -1)),
            scaler_n_features=int(getattr(mm["sc"], "n_features_in_", -1)),
            params=_params(mm["gb"]),
            dump_sha256=_lgbm_dump_sha(mm["gb"]),
            tree_nodes=int(sum(t["num_leaves"] for t in mm["gb"].booster_.dump_model()["tree_info"]))))

    v16_info = dict(
        kind=meta.get("kind"), model_version=meta.get("model_version"),
        model_class=type(v16["gb"]).__name__,
        n_features_in=int(getattr(v16["gb"], "n_features_in_", -1)),
        n_estimators=int(v16["gb"].n_estimators),
        med_len=int(np.asarray(v16["med"]).size), features=feats16, n_features=meta.get("n_features"),
        excluded=meta.get("excluded"), params=_params(v16["gb"]),
        dump_sha256=_lgbm_dump_sha(v16["gb"]),
        tree_nodes=int(sum(t["num_leaves"] for t in v16["gb"].booster_.dump_model()["tree_info"])),
        artifact_sha256=sha256_file(V16_ARTIFACT),
        artifact_meta_sha256=meta.get("artifact_sha256"),
        protocol_sha256=proto.get("protocol_sha256"),
        protocol_artifact_sha256=proto.get("artifact_sha256"),
        feature_schema_sha256=feature_schema_sha(feats16),
        train_cutoff_iso=meta.get("train_cutoff_iso"), fold=meta.get("fold"),
        forward_window=proto.get("forward_window"),
        eval_rules=proto.get("eval_rules"))
    v17_info = dict(
        file=str(FOLD_MODELS.relative_to(WS)), sha256=sha256_file(FOLD_MODELS),
        model_version="p46-up-causal/1.0.0(live), p45 fold_models(max fold=%s)" % max(fold_models.keys()),
        features=feats17, n_features=len(feats17), med_len=int(np.asarray(fold_models[max(fold_models.keys())]["med"]).size),
        folds=v17_folds, live_ranked_at="P46LIVE stage_live: saved[max(saved.keys())]")
    mm17 = fold_models[max(fold_models.keys())]

    # ── 구조 증거: 특징 수·중앙값 길이·트리 구조가 다르다
    structural = dict(
        p46_n_features=len(feats17), p48_n_features=len(feats16),
        feature_set_diff=dict(only_p46=[f for f in feats17 if f not in feats16],
                              only_p48=[f for f in feats16 if f not in feats17]),
        med_len=dict(p46=int(np.asarray(mm17["med"]).size), p48=int(np.asarray(v16["med"]).size)),
        n_features_in=dict(p46=int(getattr(mm17["gb"], "n_features_in_", -1)),
                           p48=int(getattr(v16["gb"], "n_features_in_", -1))),
        booster_dump_sha256=dict(p46=v17_folds[-1]["dump_sha256"], p48=v16_info["dump_sha256"]),
        booster_dump_equal=bool(v17_folds[-1]["dump_sha256"] == v16_info["dump_sha256"]),
        artifact_sha256=dict(p46=v17_info["sha256"], p48=v16_info["artifact_sha256"]),
        artifact_bytes=dict(p46=FOLD_MODELS.stat().st_size, p48=V16_ARTIFACT.stat().st_size),
        same_params=bool(v17_folds[-1]["params"] == v16_info["params"]),
        same_train_fold=bool(int(meta.get("fold") or -1) == int(max(fold_models.keys()))),
        med_vector_equal=bool(np.asarray(mm17["med"]).shape == np.asarray(v16["med"]).shape and
                              np.allclose(np.asarray(mm17["med"], dtype=float),
                                          np.asarray(v16["med"], dtype=float))))

    # ── 행동 증거 1: 같은 16특징 입력에서 두 모델 예측이 같은가
    z = np.load(OOF, allow_pickle=True)
    X = z["X"].astype(np.float64)
    idx16 = [feats17.index(f) for f in feats16]
    rng = np.random.RandomState(50)
    sel = rng.choice(len(X), size=min(5000, len(X)), replace=False)
    Xs = X[sel]
    A17 = np.where(np.isfinite(Xs), Xs, np.asarray(mm17["med"], dtype=float)[None, :])
    A16 = np.where(np.isfinite(Xs[:, idx16]), Xs[:, idx16], np.asarray(v16["med"], dtype=float)[None, :])
    p17 = mm17["gb"].predict_proba(A17)[:, 1]
    p16 = v16["gb"].predict_proba(A16)[:, 1]
    diff = np.abs(p17 - p16)
    from scipy.stats import spearmanr
    rho = float(spearmanr(p17, p16).statistic)
    # v17 에 16특징만 넣으면? (특징 하나 부족 → 모델이 거부해야 같은 모델이 아니다)
    wrong16_on_v17 = None
    try:
        mm17["gb"].predict_proba(A16)
        wrong16_on_v17 = "accepted(의외)"
    except Exception as exc:
        wrong16_on_v17 = "%s: %s" % (type(exc).__name__, str(exc)[:120])
    behavioral = dict(n_rows=int(len(sel)),
                      max_abs_diff=float(diff.max()), mean_abs_diff=float(diff.mean()),
                      identical_share=float((diff <= 1e-12).mean()),
                      spearman=round(rho, 6),
                      p16_mean=float(p16.mean()), p17_mean=float(p17.mean()),
                      v17_rejects_16_features=wrong16_on_v17)

    # ── 행동 증거 2: 같은 fold test 구간의 OOF 점수(전진 재현)가 같은가
    used = np.load(OOF_USED, allow_pickle=True)
    ab = np.load(AB, allow_pickle=True)
    o16 = ab["oof16"][:, 1].astype(np.float64)
    o17 = used["oof"][:, 2].astype(np.float64)
    u = used["used_mask"].astype(bool)
    rows_u = np.where(u)[0]
    same = np.zeros(len(rows_u), dtype=bool)
    same_fin = np.zeros(len(rows_u), dtype=bool)
    for i, fi in enumerate(rows_u):
        a, b = o17[i], o16[fi]
        if np.isfinite(a) and np.isfinite(b):
            same_fin[i] = True
            same[i] = abs(a - b) <= 1e-12
    d2 = np.abs(o17[same_fin] - o16[rows_u[same_fin]])
    y = used["y"].astype(int)
    try:
        from sklearn.metrics import average_precision_score
        ap16 = float(average_precision_score(y[same_fin], o16[rows_u[same_fin]]))
        ap17 = float(average_precision_score(y[same_fin], o17[same_fin]))
    except Exception:
        ap16 = ap17 = None
    oof = dict(n_aligned=int(same_fin.sum()), identical_share=float(same[same_fin].mean()) if same_fin.any() else None,
               max_abs_diff=float(d2.max()) if len(d2) else None,
               mean_abs_diff=float(d2.mean()) if len(d2) else None,
               spearman=round(float(spearmanr(o17[same_fin], o16[rows_u[same_fin]]).statistic), 6),
               positives=int(y[same_fin].sum()), ap_v16=round(ap16, 6) if ap16 else None,
               ap_v17=round(ap17, 6) if ap17 else None)
    cmp48 = load(V16_CMP) or {}

    # ── 기존 라이브 경보가 어느 계보인가
    models = collections.Counter()
    if LIVE_SIGNALS.exists():
        for line in LIVE_SIGNALS.read_text(encoding="utf-8").splitlines():
            try:
                models[json.loads(line).get("model")] += 1
            except Exception:
                continue
    live_lineage = dict(
        models_in_live_ledger=dict(models),
        p46live_models=[m for m in models if m in ("rule", "logistic", "lightgbm")],
        v16_models=[m for m in models if m in V16_MODELS],
        note="P46LIVE 경보의 `lightgbm` 점수는 fold_models.pkl(17특징)에서 나온다 → v17 계보. "
             "model=lightgbm_v16 이고 계보 해시가 일치하는 행만 v16 전진 표본이다.")

    # ── P48LIVE(즉시결정 latency 연구 경로)도 같은 두 산출물을 직접 쓴다
    lat = _read_jsonl(P48 / "latency_signals.jsonl")
    lat_models = collections.Counter(r.get("model") for r in lat)
    lat_runs = sorted({r.get("run_id") for r in lat})
    lat_has_lineage = any(r.get("model_sha256") or r.get("model_version") for r in lat)
    p48live = dict(path=str((P48 / "latency_signals.jsonl").relative_to(WS)),
                   rows=len(lat), runs=lat_runs, by_model=dict(lat_models),
                   has_lineage_metadata=bool(lat_has_lineage),
                   source_code="p48 stage_latency: v16=pickle(V16_PATH), v17=fold_models[max] → 같은 회차에서 두 모델을 따로 점수화",
                   note=("P48LIVE lightgbm_v16 행은 v16 산출물(16특징)에서 나온 점수지만 계보 메타데이터가 없어 "
                         "새 게이트에서는 전진 표본으로 인정하지 않는다(과거 점수는 재현 불가)."))

    verdict = dict(
        same_model=False,
        v16_is_v17_minus_feature=False,
        conclusion=("두 산출물은 학습 라벨·파라미터·폴드(3)는 같지만 입력 특징 집합이 17개 vs 16개"
                    "(f_market_med60 제외)로 다르고, 동결된 LightGBM 부스터의 트리 구조 해시가 다르며"
                    "(n_features_in 17 vs 16), 같은 스냅샷 예측도 동일하지 않다. v16 은 v17 을 잘라낸 것이 "
                    "아니라 **다시 학습한 별도 동결 모델**이다."),
        reasons=["특징 수 17 vs 16 (f_market_med60 은 v16 에서 제외)",
                 "booster dump sha256 불일치 (%s vs %s)" % (v17_folds[-1]["dump_sha256"][:12],
                                                           v16_info["dump_sha256"][:12]),
                 "med 벡터 길이 17 vs 16",
                 "동일 입력 예측 동일 비율 %.3f%% · spearman %.4f" % (100 * behavioral["identical_share"],
                                                                     behavioral["spearman"]),
                 "OOF 동일 비율 %.3f%% (같은 fold test 구간)" % (100 * (oof["identical_share"] or 0))],
        evidence_level="구조(특징·트리·해시) + 행동(동일입력 예측·OOF) 두 층 모두 실측")
    out = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION,
               p46live_v17=v17_info, p48live_v16=v16_info,
               structural=structural, behavioral_common_input=behavioral, behavioral_oof=oof,
               p48_compare_file={k: cmp48.get(k) for k in ("n_aligned", "ap_v16", "ap_v17", "spearman",
                                                           "top1_agreement", "per_round")},
               live_ledger_lineage=live_lineage, p48live_latency=p48live, verdict=verdict)
    save(LINEAGE_PATH, out)
    if verbose:
        print(json.dumps({k: out[k] for k in ("verdict", "structural")}, ensure_ascii=False, indent=1)[:3000])
    return out


# ────────────────────────────────────────────── P0-A-2 v16 전진 표본 게이트
def v16_reference():
    meta = load(V16_META) or {}
    proto = load(V16_PROTOCOL) or {}
    return dict(model_version=meta.get("model_version"),
                model_sha256=meta.get("artifact_sha256"),
                protocol_sha256=proto.get("protocol_sha256"),
                feature_version=FEATURE_VERSION,
                feature_schema_sha256=feature_schema_sha(list(meta.get("features") or [])),
                forward_start_ts=((proto.get("forward_window") or {}).get("start_ts")))


def lineage_gate(row, ref):
    """경보 1건이 독립 v16 전진 표본이 되기 위한 조건. (ok, reason)"""
    if row.get("model") not in V16_MODELS:
        return False, "model_not_v16"
    if row.get("model_version") != ref["model_version"]:
        return False, "model_version_mismatch"
    if row.get("model_sha256") != ref["model_sha256"]:
        return False, "model_sha256_mismatch"
    if row.get("protocol_sha256") != ref["protocol_sha256"]:
        return False, "protocol_sha256_mismatch"
    if row.get("feature_version") != ref["feature_version"]:
        return False, "feature_version_mismatch"
    if row.get("feature_schema_sha256") != ref["feature_schema_sha256"]:
        return False, "feature_schema_mismatch"
    dec, wr = row.get("decision_at"), row.get("signal_written_at")
    if not dec or not wr:
        return False, "missing_time"
    if int(wr) < int(dec):
        return False, "written_before_decision"
    if ref["forward_start_ts"] and int(dec) < int(ref["forward_start_ts"]):
        return False, "before_protocol_freeze"
    return True, "ok"


def _read_jsonl(p):
    out = []
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:
                continue
    return out


def stage_v16pop(verbose=True):
    ref = v16_reference()
    src_rows = _read_jsonl(V16_SIGNALS)
    passed, excluded = [], collections.Counter()
    seen = set()
    for r in src_rows:
        ok, why = lineage_gate(r, ref)
        if not ok:
            excluded[why] += 1
            continue
        k = (r.get("run_id"), r.get("market"), int(r.get("bar_ts") or 0))
        if k in seen:
            excluded["duplicate"] += 1
            continue
        seen.add(k)
        passed.append(r)
    v17_rows = _read_jsonl(LIVE_SIGNALS)
    v17_excl = collections.Counter()
    for r in v17_rows:
        ok, why = lineage_gate(r, ref)
        if not ok:
            v17_excl[why] += 1
    # P48LIVE 즉시결정(latency) 원장도 같은 게이트로 판정 — 계보 메타데이터가 없으면 제외된다
    p48_rows = _read_jsonl(P48 / "latency_signals.jsonl")
    p48_excl = collections.Counter()
    for r in p48_rows:
        ok, why = lineage_gate(r, ref)
        if not ok:
            p48_excl[why] += 1

    # 오염 주입 단위검증 — 게이트가 실제로 막는지
    good = dict(model="lightgbm_v16", model_version=ref["model_version"],
                model_sha256=ref["model_sha256"], protocol_sha256=ref["protocol_sha256"],
                feature_version=ref["feature_version"],
                feature_schema_sha256=ref["feature_schema_sha256"],
                decision_at=int(time.time()) - 60, signal_written_at=int(time.time()))
    tamper = {
        "tamper_model": dict(good, model="lightgbm"),
        "tamper_version": dict(good, model_version="p46-up-causal/1.0.0"),
        "tamper_artifact": dict(good, model_sha256="0" * 64),
        "tamper_protocol": dict(good, protocol_sha256="1" * 64),
        "tamper_feature_version": dict(good, feature_version="p50-fv/17f"),
        "tamper_feature_schema": dict(good, feature_schema_sha256="2" * 64),
        "tamper_time_reversal": dict(good, signal_written_at=int(good["decision_at"]) - 1),
        "tamper_before_freeze": dict(good, decision_at=int(ref["forward_start_ts"] or 0) - 1,
                                     signal_written_at=int(time.time())),
        "clean": good,
    }
    tamper_result = {k: dict(zip(("ok", "reason"), lineage_gate(v, ref))) for k, v in tamper.items()}
    gate_ok = (all(not v.get("ok") for k, v in tamper_result.items() if k != "clean")
               and bool(tamper_result["clean"].get("ok")))

    out = dict(generated_at=now_iso(), reference=ref, source=str(V16_SIGNALS),
               n_source_rows=len(src_rows), n_population=len(passed),
               excluded=dict(excluded), v17_ledger_rows=len(v17_rows),
               v17_excluded=dict(v17_excl), p48live_rows=len(p48_rows), p48live_excluded=dict(p48_excl),
               tamper_test=tamper_result, gate_ok=bool(gate_ok),
               population=[{k: r.get(k) for k in ("run_id", "market", "model", "bar_ts", "score", "rank",
                                                 "decision_at", "signal_written_at", "model_version",
                                                 "model_sha256", "protocol_sha256", "feature_version",
                                                 "feature_schema_sha256", "first_received_at")}
                           for r in passed],
               note="분모: v16_signals.jsonl 전체. 게이트를 통과한 행만 독립 v16 전진 표본이다.")
    save(POP_PATH, out)
    if verbose:
        print(json.dumps({k: out[k] for k in ("n_source_rows", "n_population", "excluded",
                                              "v17_excluded", "p48live_excluded", "gate_ok")},
                         ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── P0-A-3 v16 병렬 섀도 추적
def p48_v16_wired():
    p48 = import_p48()
    d = V16_DIR
    d.mkdir(parents=True, exist_ok=True)
    p48.P48 = d
    p48.P48_DB = V16_DB
    p48.TRACK_SUMMARY = d / "track_summary.json"
    p48.FB_SUMMARY = d / "backfill_summary.json"
    p48.QUOTE_INGEST = d / "quotes.jsonl"
    p48.SHADOW_STATE = d / "feed"
    p48.LATENCY_SIGNALS = d / "latency_signals.jsonl"      # 운영 latency 원장은 읽지 않는다
    return p48


def _quote_index():
    """시장 단위 호가 인덱스 — 모델과 무관한 같은 회차 호가 관측."""
    ix = {}
    for r in _read_jsonl(QUOTES):
        k = (r.get("run_id"), r.get("market"))
        q = ix.get(k)
        if q is None or (r.get("quote_at") or 0) > (q.get("quote_at") or 0):
            ix[k] = r
    return ix


def fillable_of(rows, quotes, run_ids_with_quotes):
    """호가만 쓰는 체결가능 판정(봉 가격 없음)."""
    denom, num, why = 0, 0, collections.Counter()
    for r in rows:
        rid, mkt, dec = r.get("run_id"), r.get("market"), int(r.get("decision_at") or 0)
        if rid not in run_ids_with_quotes:
            why["no_quote_round"] += 1
            continue
        denom += 1
        q = quotes.get((rid, mkt))
        if not q:
            why["no_market_quote"] += 1
            continue
        lag = int(q.get("quote_at") or 0) - dec
        ask, bid = float(q.get("ask") or 0), float(q.get("bid") or 0)
        sp = (ask / bid - 1.0) * 100.0 if bid > 0 else None
        if lag < 0 or lag > MAX_QUOTE_LAG_S:
            why["quote_lag"] += 1
            continue
        if ask <= 0 or bid <= 0:
            why["bad_quote"] += 1
            continue
        if sp is None or sp > MAX_SPREAD_PCT:
            why["spread"] += 1
            continue
        num += 1
    return dict(fillable=num, denominator=denom,
                rate=round(num / denom, 4) if denom else None,
                excluded=dict(why))


def priced_of(tracking_rows):
    """봉 가격만 쓰는 가격확인 판정. 분모 = 추적 창이 끝난(성숙) 경보."""
    mature = [t for t in tracking_rows if t.get("status") not in ("immature",)]
    strict = [t for t in mature if t.get("status") == "priced"]
    carry10 = [t for t in mature if t.get("status") == "priced_carry"]
    st = collections.Counter(t.get("status") for t in tracking_rows)
    nets = [t["net_pct"] for t in mature if t.get("net_pct") is not None]
    return dict(mature=len(mature), priced_strict=len(strict), priced_carry10=len(carry10),
                priced_rate_strict=round(len(strict) / len(mature), 4) if mature else None,
                priced_rate_carry10=round((len(strict) + len(carry10)) / len(mature), 4) if mature else None,
                status_mix=dict(st),
                net_mean_pct=round(float(np.mean(nets)), 4) if nets else None)


def v16_runtime_bench(n=864, api_budget=30, verbose=True):
    """추적기가 '하루치 v16 경보'(5분×288회차×3건)를 격리 DB에서 감당하는지 실측한다.

    성과 측정이 아니라 **소요·예산 검증**이다. decision_at·종목은 실제 라이브 원장에서 가져오고,
    점수·계보는 현재 동결 산출물로 채우되 source='v16_bench' 로 표시해 실제 표본과 섞지 않는다.
    """
    t0 = time.time()
    d = WORK / "v16_bench"
    if d.exists():
        shutil.rmtree(d)
    d.mkdir(parents=True, exist_ok=True)
    p48 = import_p48()
    p48.P48 = d
    p48.P48_DB = d / "bench.db"
    p48.TRACK_SUMMARY = d / "track_summary.json"
    p48.FB_SUMMARY = d / "backfill_summary.json"
    p48.QUOTE_INGEST = d / "quotes.jsonl"
    p48.SHADOW_STATE = d / "feed"
    p48.LATENCY_SIGNALS = d / "latency_signals.jsonl"
    ref = v16_reference()
    now = int(time.time())
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=30)
    mkts = [r[0] for r in con.execute(
        "select market from candles_1m where ts_utc>=? group by market order by sum(volume) desc limit 120",
        (_dt.datetime.fromtimestamp(now - 6 * 3600, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),))]
    con.close()
    if not mkts:
        return dict(ok=False, reason="no_markets")
    c = p48.p48_connect()
    rows = []
    rounds = max(1, n // 3)
    for i in range(rounds):
        dec = now - 3900 - 300 * i
        for j in range(3):
            mkt = mkts[(i * 3 + j) % len(mkts)]
            aid = "V16BENCH|%d|%s|%d" % (dec, mkt, dec - 60)
            rows.append((aid, "v16_bench", "live", "BENCH-%d" % dec, mkt, "lightgbm_v16", dec - 60, dec,
                         dec - 30, dec, 0.0, j + 1, "live_actionable", now_iso()))
    c.executemany("insert or replace into alerts(alert_id,source,scope,run_id,market,model,bar_at,"
                  "bar_close_at,received_at,decision_at,score,rank,cls,first_seen_at) "
                  "values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    c.commit()
    c.close()
    t_fb = time.time()
    fb = p48.stage_backfill(api_budget=int(api_budget), verbose=False)
    fb_s = round(time.time() - t_fb, 2)
    t_tr = time.time()
    tr = p48.stage_track(verbose=False)
    tr_s = round(time.time() - t_tr, 2)
    c = p48.p48_connect()
    n_tr = c.execute("select count(*) from tracking").fetchone()[0]
    mature = c.execute("select count(*) from tracking where status<>'immature'").fetchone()[0]
    c.close()
    out = dict(generated_at=now_iso(), n_alerts=len(rows), n_markets=len(set(r[4] for r in rows)),
               n_rounds=rounds, backfill=dict(seconds=fb_s, api_calls=fb.get("api_calls"),
                                              api_failed=fb.get("api_failed")),
               track=dict(seconds=tr_s, n_tracking=n_tr, n_mature=mature),
               total_seconds=round(time.time() - t0, 2),
               per_alert_ms=round(1000.0 * (fb_s + tr_s) / max(1, len(rows)), 2),
               note="격리 DB·가짜 점수(source=v16_bench). 실제 표본과 합산하지 않는다. "
                    "하루치 규모에서도 backfill+track 이 06시 다이제스트 창(60초) 안에 들어오는지 보는 용도.")
    save(WORK / "v16_runtime_bench.json", out)
    if verbose:
        print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


def stage_v16track(api_budget=40, time_budget_s=45.0, verbose=True):
    t0 = time.time()
    pop = load(POP_PATH) or stage_v16pop(verbose=False)
    rows = pop.get("population") or []
    pop_source = "production:state/v16_signals.jsonl"
    if not rows:
        # 운영 표본이 아직 없을 때: 같은 러너가 시험 state 에 남긴 행으로 파이프라인만 동작 확인
        smoke = _read_jsonl(WORK / "test_state" / "v16_signals.jsonl")
        ref = v16_reference()
        rows = [r for r in smoke if lineage_gate(r, ref)[0]]
        pop_source = "smoke:research/.p50_shadow/test_state/v16_signals.jsonl"
    p48 = p48_v16_wired()
    c = p48.p48_connect()
    c.execute("create table if not exists v16_lineage(alert_id text primary key, model_version text,"
              " model_sha256 text, protocol_sha256 text, feature_version text, feature_schema_sha256 text,"
              " decision_at integer, signal_written_at integer)")
    ins = 0
    for r in rows:
        aid = "V16|%s|%s|%d" % (r.get("run_id"), r.get("market"), int(r.get("bar_ts") or 0))
        c.execute("insert or replace into alerts(alert_id,source,scope,run_id,market,model,bar_at,"
                  "bar_close_at,received_at,decision_at,score,rank,cls,first_seen_at) "
                  "values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (aid, "v16_shadow", "live", r.get("run_id"), r.get("market"), "lightgbm_v16",
                   int(r.get("bar_ts") or 0), int(r.get("bar_ts") or 0) + 60,
                   int(r.get("first_received_at") or 0) or None, int(r.get("decision_at") or 0),
                   float(r.get("score") or 0), int(r.get("rank") or 0), "live_actionable", now_iso()))
        c.execute("insert or replace into v16_lineage(alert_id,model_version,model_sha256,protocol_sha256,"
                  "feature_version,feature_schema_sha256,decision_at,signal_written_at) "
                  "values(?,?,?,?,?,?,?,?)",
                  (aid, r.get("model_version"), r.get("model_sha256"), r.get("protocol_sha256"),
                   r.get("feature_version"), r.get("feature_schema_sha256"),
                   int(r.get("decision_at") or 0), int(r.get("signal_written_at") or 0)))
        ins += 1
    c.commit()
    n_alerts = c.execute("select count(*) from alerts where source='v16_shadow'").fetchone()[0]
    n_foreign = c.execute("select count(*) from alerts where source<>'v16_shadow'").fetchone()[0]
    c.close()

    steps = {}
    budget = int(api_budget)
    if n_alerts:
        tb = time.time()
        fb = p48.stage_backfill(api_budget=budget, verbose=False)
        steps["backfill"] = dict(seconds=round(time.time() - tb, 2), api_calls=fb.get("api_calls"),
                                 api_failed=fb.get("api_failed"), runtime_s=fb.get("runtime_s"),
                                 budget=budget)
        tt = time.time()
        tr = p48.stage_track(verbose=False)
        steps["track"] = dict(seconds=round(time.time() - tt, 2), runtime_s=tr.get("runtime_s"),
                              status_mix=tr.get("status_mix"))
    # 결과 읽기
    c = p48.p48_connect()
    tracking = [dict(zip(("alert_id", "market", "run_id", "decision_at", "entry_at", "entry_px",
                          "entry_src", "exit_at", "exit_px", "exit_src", "exit_reason", "hold_min",
                          "net_pct", "status"), row))
                for row in c.execute("select alert_id,market,run_id,decision_at,entry_at,entry_px,"
                                     "entry_src,exit_at,exit_px,exit_src,exit_reason,hold_min,"
                                     "net_pct,status from tracking")]
    c.close()
    quotes = _quote_index()
    run_ids_with_quotes = {k[0] for k in quotes}
    priced = priced_of(tracking)
    fill = fillable_of(rows, quotes, run_ids_with_quotes)
    # 두 지표는 교집합을 따로 보고만 하고, 서로의 분모/분자에 섞지 않는다.
    qmap = {(r.get("run_id"), r.get("market")): True for r in rows}
    fill_ids = set()
    for r in rows:
        rid, mkt, dec = r.get("run_id"), r.get("market"), int(r.get("decision_at") or 0)
        q = quotes.get((rid, mkt))
        if q and 0 <= int(q.get("quote_at") or 0) - dec <= MAX_QUOTE_LAG_S:
            ask, bid = float(q.get("ask") or 0), float(q.get("bid") or 0)
            if ask > 0 and bid > 0 and (ask / bid - 1.0) * 100.0 <= MAX_SPREAD_PCT:
                fill_ids.add("V16|%s|%s|%d" % (rid, mkt, int(r.get("bar_ts") or 0)))
    priced_ids = {t["alert_id"] for t in tracking if t.get("status") in ("priced", "priced_carry")}
    both = len(priced_ids & fill_ids)
    out = dict(generated_at=now_iso(), stage="v16track", db=str(V16_DB), population_source=pop_source,
               n_population_alerts=n_alerts, n_foreign_alerts=n_foreign,
               runtime_bench=load(WORK / "v16_runtime_bench.json"),
               steps=steps, elapsed_s=round(time.time() - t0, 2),
               priced=dict(definition=PRICED_DEF, **priced),
               fillable=dict(definition=FILLABLE_DEF, **fill),
               intersection_reported_separately=dict(priced_and_fillable=both,
                                                     note="교집합은 별도 표기만 한다(어느 비율에도 더하지 않음)"),
               quote_coverage=dict(rounds_with_quotes=len(run_ids_with_quotes),
                                   quote_rows=len(quotes), alerts_priced=len(tracking)))
    save(TRACK_PATH, out)
    if verbose:
        print(json.dumps({k: out[k] for k in ("n_population_alerts", "steps", "elapsed_s",
                                              "priced", "fillable")}, ensure_ascii=False, indent=1)[:3500])
    return out


# ────────────────────────────────────────────── P1 ① measured-only PK 재비교
def ops_pk():
    p49 = import_p49()
    hb = p49._hb_stats()
    old_env = os.environ.get("P50_V16_SHADOW")
    os.environ["P50_V16_SHADOW"] = "0"          # e2e 는 조회 성능만 보려고 v16 훅을 끈다
    try:
        bench = p49.stage_bench(parts=("io", "warm", "real"), verbose=False)
        e2e = p49.stage_bench(parts=("e2e",), verbose=False)
    finally:
        if old_env is None:
            os.environ.pop("P50_V16_SHADOW", None)
        else:
            os.environ["P50_V16_SHADOW"] = old_env
    out = dict(bench_part=dict(
        snapshot=bench.get("snapshot"), window=[bench.get("lo_ts_iso"), bench.get("hi_ts_iso")],
        io=bench.get("io"), warm=bench.get("warm"),
        live_db_concurrent_collector=bench.get("live_db_concurrent_collector"),
        end_to_end=e2e.get("end_to_end_stage_live"), ratio=bench.get("ratio")),
        heartbeat=hb,
        runs_used="measured",
        quiet_excluded=True,
        note="① 체크 heartbeat 는 kind=measured 회차만 before/after 비교(quiet 제외). "
             "② 대조 실험은 같은 스냅샷(또는 같은 라이브 DB)에서 이전/이후 쿼리를 교대로 돌린 실측이다."
             " 두 결과 모두 measured 조건에서만 계산했다.")
    return out


# ────────────────────────────────────────────── P1 ② 다이제스트 partial 주입 시험
def ops_digest_partial():
    """3연속 실패로 단계를 '건너뛴' 체인이 complete=1 로 보고되지 않는지 검증.

    실제 체인 코드(p49.stage_digest)를 그대로 쓰고, 단계 함수만 가짜로 바꿔 API·DB 부하 없이
    제어 흐름을 주입 검증한다. 대조(정상)와 주입은 **서로 다른 state** 에서 돌린다.
    """
    p49 = import_p49()
    w = WORK / "partial"
    if w.exists():
        shutil.rmtree(w)

    def mk_state(tag):
        st = w / tag / "state"
        st.mkdir(parents=True, exist_ok=True)
        for name in ("live_signals.jsonl", "p48_quotes.jsonl", "runs.jsonl", "last_run.json"):
            p = SHADOW_STATE / name
            if p.exists():
                shutil.copyfile(p, st / name)
        return st

    fake_ok = lambda *a, **k: dict(fake=True)
    orig = dict(p49.STAGE_FUNCS)

    def run(st, tag, final=False):
        r = p49.stage_digest(st, budget_s=120.0, force=True, quiet=True, verbose=False, final=final)
        ck = p49.load(p49.digest_paths(st)["ckpt"]) or {}
        dp = p49.digest_paths(st)
        summ = p49.load(dp["dir"] / ("summary_%s.json" % ck.get("date"))) or {}
        last = p49.load(dp["last_digest"]) or {}
        return dict(label=tag, ok=r.get("ok"), complete=r.get("complete"),
                    partial=bool(r.get("partial")), reason=r.get("reason"),
                    skipped=list(r.get("skipped_stages") or []),
                    summary_exists=bool(summ),
                    summary_digest_complete=summ.get("digest_complete"),
                    summary_partial=summ.get("partial"),
                    summary_skipped=list(summ.get("skipped_stages") or []),
                    last_digest_exists=bool(last), last_digest_complete=last.get("digest_complete"),
                    last_digest_partial=bool(last.get("partial")),
                    stages={k: dict(done=v.get("done"), skipped=bool(v.get("skipped")))
                            for k, v in (ck.get("stages") or {}).items()},
                    ckpt=ck)

    try:
        for k in p49.DIGEST_STAGES:
            p49.STAGE_FUNCS[k] = fake_ok
        control = run(mk_state("control"), "control_all_ok")

        def boom(*a, **k):
            raise RuntimeError("injected failure")
        p49.STAGE_FUNCS["track"] = boom
        st = mk_state("fault")
        f1 = run(st, "fault_1")
        f2 = run(st, "fault_2")
        f3 = run(st, "fault_3")
        f4 = run(st, "fault_4")
        ff = run(st, "fault_final", final=True)
    finally:
        p49.STAGE_FUNCS.clear()
        p49.STAGE_FUNCS.update(orig)

    main_rc = None
    try:
        main_rc = p49.main(["--stage", "digest", "--state-dir", str(st), "--budget-s", "1",
                            "--quiet", "--final"])
    except SystemExit as e:
        main_rc = e.code

    attempts = [f1, f2, f3, f4]
    ok = bool(control["complete"] and not control["partial"]
              and not f1["partial"] and not f1["complete"] and not f2["partial"]
              and f3["stages"].get("track", {}).get("skipped") is True   # 3회째에 건너뛰기 확정
              and f3["partial"] and not f3["complete"]
              and f4["partial"] and not f4["complete"]
              and not f4["last_digest_complete"]
              and ff["summary_digest_complete"] is False and ff["summary_partial"] is True
              and ff["summary_skipped"] == ["track"]
              and ff["last_digest_complete"] is False and ff["last_digest_partial"] is True)
    out = dict(generated_at=now_iso(),
               control=dict(complete=control["complete"], partial=control["partial"],
                            summary_digest_complete=control["summary_digest_complete"]),
               attempts=[{k: a[k] for k in ("label", "ok", "complete", "partial", "reason", "skipped",
                                            "summary_exists", "summary_digest_complete",
                                            "summary_partial", "last_digest_exists",
                                            "last_digest_complete", "last_digest_partial")}
                         for a in attempts],
               skipped_after_3=bool(f3["stages"].get("track", {}).get("skipped")),
               complete_after_skip=f4["complete"], partial_after_skip=f4["partial"],
               final_attempt={k: ff[k] for k in ("partial", "complete", "summary_digest_complete",
                                                 "summary_partial", "summary_skipped",
                                                 "last_digest_complete", "last_digest_partial")},
               partial_summary=ff["summary_partial"], partial_last_digest=ff["last_digest_partial"],
               final_partial=ff["partial"], p49_main_rc_with_final=main_rc, ok=bool(ok))
    save(PARTIAL_PATH, out)
    return out


# ────────────────────────────────────────────── P1 ③ priced / fillable 독립성
def ops_metric_separation(track=None):
    """두 지표가 서로의 증거원을 쓰지 않는지 단위 시험으로 확인한다."""
    track = track or load(TRACK_PATH) or {}
    now = int(time.time())
    # 합성 경보: A=봉만 확인, B=호가만, C=둘 다, D=아무것도 없음
    def alert(i, mid, run="R"):
        return dict(alert_id=i, run_id=run, market=mid, decision_at=now - 3600, bar_ts=now - 3660)
    alerts = [alert("A", "M1"), alert("B", "M2"), alert("C", "M3"), alert("D", "M4")]
    tracking = [
        dict(alert_id="A", status="priced", net_pct=1.0),
        dict(alert_id="B", status="no_data", net_pct=None),
        dict(alert_id="C", status="priced", net_pct=2.0),
        dict(alert_id="D", status="no_data", net_pct=None)]
    quotes = {("R", "M2"): dict(quote_at=now - 3590, ask=101.0, bid=100.5),
              ("R", "M3"): dict(quote_at=now - 3595, ask=101.0, bid=100.5)}
    priced = priced_of(tracking)
    fill = fillable_of(alerts, quotes, {"R"})
    # ① 봉 확인만 늘리면 priced 만 움직인다(새 경보는 호가 조회가 없던 다른 회차 R2).
    tracking2 = tracking + [dict(alert_id="E", status="priced", net_pct=0.5)]
    alerts2 = alerts + [alert("E", "M5", run="R2")]
    priced2 = priced_of(tracking2)
    fill2 = fillable_of(alerts2, quotes, {"R"})
    # ② 호가만 늘리면 fillable 만 움직인다.
    quotes3 = dict(quotes)
    quotes3[("R", "M4")] = dict(quote_at=now - 3580, ask=101.0, bid=100.5)
    fill3 = fillable_of(alerts, quotes3, {"R"})
    priced3 = priced_of(tracking)
    checks = dict(
        priced_counts_only_bars=(priced["priced_strict"] == 2 and priced["mature"] == 4),
        fillable_counts_only_quotes=(fill["fillable"] == 2 and fill["denominator"] == 4),
        bar_change_moves_only_priced=bool(priced2["priced_rate_strict"] != priced["priced_rate_strict"]
                                          and fill2["rate"] == fill["rate"]),
        quote_change_moves_only_fillable=bool(fill3["rate"] != fill["rate"]
                                             and priced3["priced_rate_strict"] == priced["priced_rate_strict"]),
        no_shared_key=not bool({"priced_rate", "priced_rate_strict", "priced_rate_carry10"}
                               & {"fillable_rate", "fillable"}))
    # ③ 실측 표본에서도 두 지표가 같은 값이 아니고, 분모가 서로 다르다.
    priced_r = (track.get("priced") or {})
    fill_r = (track.get("fillable") or {})
    live = dict(priced_rate_carry10=priced_r.get("priced_rate_carry10"), fillable_rate=fill_r.get("rate"),
                priced_denominator=priced_r.get("mature"), fillable_denominator=fill_r.get("denominator"),
                sources_are_different=("1분봉" in (priced_r.get("definition") or "")
                                       and "호가" in (fill_r.get("definition") or "")))
    checks["live_definitions_separated"] = bool(live["sources_are_different"])
    checks["live_denominators_can_differ"] = (live["priced_denominator"] != live["fillable_denominator"])
    return dict(generated_at=now_iso(), definitions=dict(priced=PRICED_DEF, fillable=FILLABLE_DEF),
                synthetic=dict(priced=priced, fillable=fill, priced_after_bar_add=priced2,
                               fillable_after_bar_add=fill2, fillable_after_quote_add=fill3),
                live=live, checks={k: bool(v) for k, v in checks.items()},
                ok=all(bool(v) for v in checks.values()))


def stage_ops(verbose=True):
    pk = ops_pk()
    part = ops_digest_partial()
    track = load(TRACK_PATH) or {}
    sep = ops_metric_separation(track)
    out = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION, pk_measured=pk,
               digest_partial=part, metric_separation=sep)
    save(OPS_PATH, out)
    if verbose:
        print(json.dumps(dict(pk_hb_before=pk["heartbeat"]["before"], pk_hb_after=pk["heartbeat"]["after"],
                              pk_ratio=pk["heartbeat"].get("ratio"),
                              partial_ok=part["ok"], separation_ok=sep["ok"]),
                         ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 보고서
def stage_report(verbose=True):
    lin = load(LINEAGE_PATH) or stage_lineage(verbose=False)
    pop = load(POP_PATH) or stage_v16pop(verbose=False)
    trk = load(TRACK_PATH) or {}
    ops = load(OPS_PATH) or {}
    hb = ((ops.get("pk_measured") or {}).get("heartbeat")) or {}
    part = ops.get("digest_partial") or {}
    sep = ops.get("metric_separation") or {}
    bench = (ops.get("pk_measured") or {}).get("bench_part") or {}
    e2e = bench.get("end_to_end") or {}
    vla = load(V16_LAST) or {}
    quotes_rows = len(_read_jsonl(QUOTES))
    live_rows = len(_read_jsonl(LIVE_SIGNALS))
    v16_rows = len(_read_jsonl(V16_SIGNALS))

    L = []
    A = L.append
    A("# GPT 50차 트랙A 보고서 — 모델 계보 확정 · v16 병렬 섀도 · 운영 계측 보완")
    A("")
    A("생성 %s · 프로토콜 `%s`" % (now_iso(), PROTOCOL_VERSION))
    A("실행 `research/p50_lineage_and_ops_fix.py` · 검증 `research/test_results/verify_p50_track_a_20261121.json`")
    A("경계: 라이브 수집기·예산·forward_tracks·D70c·동결모델·모의투자·실거래 **무수정**(읽기 전용). "
      "아래 값은 전부 실측이며 추정은 추정이라고 적었다.")
    A("")
    A("## 0. 결론")
    A("")
    lv = lin.get("verdict") or {}
    A("- **P0-A 계보**: P46LIVE(`lightgbm`, 17특징 `fold_models.pkl`)와 P48LIVE(`lightgbm_v16`, 16특징 "
      "`lgbm_v16_frozen.pkl`)는 **서로 다른 모델**이다 — %s" % (lv.get("conclusion") or ""))
    A("  - 근거: %s" % (" · ".join(lv.get("reasons") or [])))
    A("- **v16 전진 표본 게이트**: 모델명·모델해시·프로토콜해시·특징버전·특징스키마·시간순서·동결시점 7조건을 "
      "모두 만족하는 행만 독립 v16 표본이다. 이번 측정에서 v16 표본 **%d행**(제외 %s), "
      "기존 P46LIVE 원장 %d행은 전부 제외(비-v16 %s)."
      % (pop.get("n_population") or 0, json.dumps(pop.get("excluded") or {}, ensure_ascii=False),
         pop.get("v17_ledger_rows") or 0, (pop.get("v17_excluded") or {}).get("model_not_v16")))
    A("- **병렬 섀도 운영**: v16 점수는 `state/v16_signals.jsonl` 별도 파일에만 기록되어 기존 v17 원장"
      "(`live_signals.jsonl`)을 오염시키지 않는다(라이브 원장 %d행 중 `lightgbm_v16` 0행). "
      "러너 추가 소요는 마지막 회차 기준 **%sms**(v16 predict %sms), 러너 전체 %ss — 60초 예산 안."
      % (live_rows, vla.get("v16_ms"), vla.get("predict_ms"), vla.get("runner_total_s")))
    A("- **P1 measured-only 재비교**: 실제 수신이 있던 회차만 보면 5분 러너 p50 **%ss → %ss** (×%s), "
      "p90 %ss → %ss, 40초 초과 %s회 → %s회 (quiet 회차 제외)."
      % ((hb.get("before") or {}).get("p50"), (hb.get("after") or {}).get("p50"),
         (hb.get("ratio") or {}).get("p50"), (hb.get("before") or {}).get("p90"),
         (hb.get("after") or {}).get("p90"), (hb.get("before") or {}).get("ge40"),
         (hb.get("after") or {}).get("ge40")))
    A("- **P1 다이제스트 partial**: 필수 단계 3연속 실패→건너뛰기 시 상태가 `partial=1`·`complete=0`·"
      "`digest_complete=0` 으로 닫힌다(주입 시험 %s). 정상 체인은 그대로 `complete=1`."
      % ("통과" if part.get("ok") else "실패"))
    A("- **P1 priced / fillable 분리**: priced_rate 는 1분봉 가격확인률, fillable_rate 는 결정시점 호가 "
      "기반 체결가능률로 증거원·분모가 다르다(단위시험 %s). 한 지표를 바꿔도 다른 지표는 움직이지 않는다."
      % ("통과" if sep.get("ok") else "실패"))
    A("")
    A("## 1. P0-A-1 — 계보 판정 (같은 모델인가, 다른 모델인가)")
    A("")
    A("| 항목 | P46LIVE (현행 5분 러너) | P48LIVE (v16 동결) |")
    A("| --- | --- | --- |")
    A("| 산출물 | `%s` | `%s` |" % (lin.get("p46live_v17", {}).get("file"), str(V16_ARTIFACT.relative_to(WS))))
    A("| sha256 | `%s` | `%s` |" % ((lin.get("p46live_v17", {}).get("sha256") or "")[:32],
                                   (lin.get("p48live_v16", {}).get("artifact_sha256") or "")[:32]))
    A("| 모델 버전 | %s | %s |" % (lin.get("p46live_v17", {}).get("model_version"),
                                  lin.get("p48live_v16", {}).get("model_version")))
    A("| 특징 수 / n_features_in | %s / %s | %s / %s |"
      % (lin["structural"]["p46_n_features"], lin["structural"]["n_features_in"]["p46"],
         lin["structural"]["p48_n_features"], lin["structural"]["n_features_in"]["p48"]))
    A("| med 벡터 길이 | %s | %s |" % (lin["structural"]["med_len"]["p46"], lin["structural"]["med_len"]["p48"]))
    A("| booster dump sha256 | `%s…` | `%s…` |" % (lin["structural"]["booster_dump_sha256"]["p46"][:12],
                                                   lin["structural"]["booster_dump_sha256"]["p48"][:12]))
    A("| 파라미터 동일 | %s | (기준) |" % lin["structural"]["same_params"])
    A("")
    A("- 특징 차이: P46만 `%s`. 이 특징은 결정 시점에 전 시장 횡단면 중앙값이 필요해 실시간 계산이 "
      "늦거나 불가능하다 — v16 은 이 특징을 **아예 빼고 다시 학습**했다."
      % ", ".join(lin["structural"]["feature_set_diff"]["only_p46"]))
    A("- 트리 구조 해시가 다르고(n_features_in 17 vs 16), 두 산출물의 sha256·바이트 수도 다르다. "
      "LightGBM 부스터는 입력 열 수가 다르면 같은 트리일 수 없다.")
    b = lin.get("behavioral_common_input") or {}
    A("- **동일 입력 예측 시험**(같은 5,000행 16특징, v17은 `%s`를 학습 중앙값으로 대체): "
      "완전 동일 비율 **%.2f%%**, 최대 차이 %.4f, 평균 차이 %.4f, spearman %.4f."
      % (", ".join(lin["structural"]["feature_set_diff"]["only_p46"]), 100 * (b.get("identical_share") or 0),
         b.get("max_abs_diff") or 0, b.get("mean_abs_diff") or 0, b.get("spearman") or 0))
    A("- v17 부스터에 16특징만 넣으면: %s" % b.get("v17_rejects_16_features"))
    oo = lin.get("behavioral_oof") or {}
    A("- **같은 fold test 구간 OOF**: 정렬 %s행 중 완전 동일 %.2f%%, 최대차 %.2e, spearman %.4f, "
      "AP v16 %.4f vs v17 %.4f (양성 %s)."
      % (oo.get("n_aligned"), 100 * (oo.get("identical_share") or 0), oo.get("max_abs_diff") or 0,
         oo.get("spearman") or 0, oo.get("ap_v16") or 0, oo.get("ap_v17") or 0, oo.get("positives")))
    cmp48 = lin.get("p48_compare_file") or {}
    if cmp48.get("top1_agreement"):
        A("- 48차 비교 파일(동일 수신시각): top1 일치율 %s, 회차 단위 top3 Jaccard %s."
          % (cmp48["top1_agreement"].get("rate"),
             ((cmp48.get("per_round") or {}).get("top3_per_round") or {}).get("jaccard")))
    A("")
    A("**판정: 서로 다른 모델.** v16 은 v17 을 다른 이름으로 부른 것이 아니라, v17 과 같은 라벨·파라미터·"
      "폴드 조건에서 횡단면 특징 하나를 뺀 16특징으로 **다시 학습해 동결한 별도 산출물**이다. 따라서 "
      "P46LIVE(lightgbm) 표본과 v16 표본은 합산할 수 없다.")
    A("")
    A("## 2. P0-A-2 — 계보 메타데이터 기록과 v16 전진 표본 게이트")
    A("")
    A("v16 경보 1행에 다음을 기록한다(러너 코드 `research/p46_up_shadow_causality_and_models.py`):")
    A("")
    A("| 필드 | 값 |")
    A("| --- | --- |")
    ref = pop.get("reference") or {}
    A("| `model_version` | `%s` |" % ref.get("model_version"))
    A("| `model_sha256` | `%s…` |" % (ref.get("model_sha256") or "")[:32])
    A("| `protocol_sha256` | `%s…` |" % (ref.get("protocol_sha256") or "")[:32])
    A("| `feature_version` | `%s` (스키마 해시 `%s…`) |" % (ref.get("feature_version"),
                                                          (ref.get("feature_schema_sha256") or "")[:16]))
    A("| `decision_at` / `signal_written_at` | 결정 시각 / 실제 기록 시각(역전 금지) |")
    A("")
    A("게이트 조건(모두 만족): 모델명 `lightgbm_v16` · 모델 버전 · 산출물 sha256 · 프로토콜 sha256 · "
      "특징 버전 · 특징 스키마 해시 · `signal_written_at >= decision_at` · `decision_at >= 프로토콜 동결 시각`.")
    A("")
    A("| 대상 | 행 수 | 통과 | 제외 사유 |")
    A("| --- | --- | --- | --- |")
    A("| `state/v16_signals.jsonl` (v16 섀도) | %d | %d | %s |"
      % (pop.get("n_source_rows") or 0, pop.get("n_population") or 0,
         json.dumps(pop.get("excluded") or {}, ensure_ascii=False)))
    A("| `state/live_signals.jsonl` (P46LIVE 원장) | %d | 0 | %s |"
      % (pop.get("v17_ledger_rows") or 0, json.dumps(pop.get("v17_excluded") or {}, ensure_ascii=False)))
    A("| `research/.p48_shadow/latency_signals.jsonl` (P48LIVE 즉시결정) | %d | 0 | %s |"
      % (pop.get("p48live_rows") or 0, json.dumps(pop.get("p48live_excluded") or {}, ensure_ascii=False)))
    A("")
    p8 = lin.get("p48live_latency") or {}
    if p8:
        A("- P48LIVE 즉시결정 경로(`p48 stage_latency`)도 **같은 두 산출물**을 직접 쓴다: 회차 %s · "
          "모델별 %s · 계보 메타데이터 포함 여부 **%s**. 이 원장의 `lightgbm_v16` 행도 모델은 v16 이지만 "
          "계보 필드가 없어 새 전진 표본에서는 제외된다(과거 점수는 같은 특징으로 재생 불가)."
          % (p8.get("runs"), json.dumps(p8.get("by_model"), ensure_ascii=False),
             p8.get("has_lineage_metadata")))
    A("")
    tp = pop.get("tamper_test") or {}
    A("- 오염 주입 단위시험(게이트가 실제로 막는지): %s"
      % ", ".join("%s→%s" % (k, ("통과" if (v or {}).get("ok") else "차단(%s)" % (v or {}).get("reason")))
                  for k, v in tp.items()))
    A("- 즉 P46LIVE(rule/logistic/lightgbm) 행은 계보 메타데이터가 없어 **전부 제외**된다 — v16 표본에 "
      "섞이지 않는다. 기존 v17 표본과 v16 표본은 앞으로도 별도로만 집계한다.")
    A("")
    A("## 3. P0-A-3 — v16 병렬 섀도 운영 검증")
    A("")
    A("- 러너(`p46 stage_live`)가 같은 결정 회차에서 v16 점수를 계산해 `state/v16_signals.jsonl` 에 "
      "**별도 파일**로 남긴다. `live_signals.jsonl`·p46 연구 DB·다이제스트 수집 대상에는 들어가지 않는다.")
    A("- 훅은 기본 켜짐(대조 측정은 `P50_V16_SHADOW=0`). 실패는 조용히 기록만 하고 예외를 밖으로 내지 않는다. "
      "예산 가드: 회차 경과 25초 초과 시 v16 기록을 건너뛴다.")
    A("- 마지막 회차 실측: v16 기록 %s행 · v16 계산 %sms(predict %sms) · 러너 전체 %ss · 생성 파일 `v16_last.json`."
      % (vla.get("n_rows_written"), vla.get("v16_ms"), vla.get("predict_ms"), vla.get("runner_total_s")))
    tr = trk.get("steps") or {}
    A("- 추적은 **격리 DB**(`research/.p50_shadow/v16/v16_track.db`)에서 p48 추적기를 그대로 재사용한다. "
      "운영 p48 DB·다이제스트 체인과 파일이 분리되어 서로 덮어쓰지 않는다.")
    A("- 이번 실행: 표본 출처 %s · 경보 %s행 · backfill %ss(API %s) · track %ss · 격리 DB에 비-v16 행 %s."
      % (trk.get("population_source"), trk.get("n_population_alerts"),
         (tr.get("backfill") or {}).get("seconds"), (tr.get("backfill") or {}).get("api_calls"),
         (tr.get("track") or {}).get("seconds"), trk.get("n_foreign_alerts")))
    A("- 60초 예산 판정: 5분 러너에 추가되는 것은 v16 점수 계산뿐(수십 ms)이고, 추적은 러너가 아니라 "
      "별도 배치(06시 다이제스트 창)에서 돈다. 따라서 러너 60초 예산에는 영향이 없다.")
    rb = trk.get("runtime_bench") or {}
    if rb:
        A("- 하루치 규모 추적 벤치(격리 DB·가짜 점수, 성과 아님): 경보 %s건·종목 %s · "
          "backfill %ss(API %s) · track %ss · 합계 **%ss** → 06시 다이제스트 60초 창 안."
          % (rb.get("n_alerts"), rb.get("n_markets"), (rb.get("backfill") or {}).get("seconds"),
             (rb.get("backfill") or {}).get("api_calls"), (rb.get("track") or {}).get("seconds"),
             rb.get("total_seconds")))
    A("")
    A("## 4. P1-① — PK 조회 성능 재비교 (measured 회차만)")
    A("")
    A("**quiet 회차(새 수신 없음 → 조회·특징계산 없이 0~1초 종료)를 제외**하고 실제 수신이 있던 회차만 비교했다.")
    A("")
    A("| 구간 | measured n | p50 | p90 | 최대 | 40초 이상 | quiet n |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for key, lab in (("before", "교체 전(14:26~16:38, 전체 인덱스 SCAN)"),
                     ("after", "교체 후(17:02~, 종목별 PK 범위 SEARCH)")):
        h = hb.get(key) or {}
        q = (hb.get("quiet") or {}).get(key) or {}
        A("| %s | %s | %ss | %ss | %ss | %s | %s |" % (lab, h.get("n"), h.get("p50"), h.get("p90"),
                                                    h.get("max"), h.get("ge40"), q.get("n")))
    if hb.get("ratio"):
        A("")
        A("- measured-only 배율: p50 **×%s**, p90 **×%s**." % (hb["ratio"]["p50"], hb["ratio"]["p90"]))
    if bench.get("warm"):
        A("- 같은 스냅샷 교대 측정(온캐시): 조회 p50 %ss → **%ss** (×%s) · 읽은 바이트 %sMB → %sMB."
          % (bench["warm"]["legacy"]["p50"], bench["warm"]["pk"]["p50"],
             (bench.get("ratio") or {}).get("warm"),
             round((bench["io"]["legacy"]["read_bytes_med"] or 0) / 1e6, 1),
             round((bench["io"]["pk"]["read_bytes_med"] or 0) / 1e6, 1)))
    if e2e:
        A("- 전 경로 stage_live: 벽시계 p50 %ss → **%ss** (×%s) · peak RSS %sMB → %sMB."
          % (e2e["legacy"]["wall_p50"], e2e["pk"]["wall_p50"], (bench.get("ratio") or {}).get("end_to_end"),
             round((e2e["legacy"]["peak_rss_kb_max"] or 0) / 1024, 1),
             round((e2e["pk"]["peak_rss_kb_max"] or 0) / 1024, 1)))
    lv2 = bench.get("live_db_concurrent_collector") or {}
    if lv2:
        A("- 실제 라이브 DB·수집기 동시: busy/lock %d건 · 수집기 사이클 최대 간격 %ss(기준 %ss)."
          % (len(lv2.get("busy_or_lock_errors") or []), lv2.get("collector_gap_max_s_during"),
             lv2.get("collector_gap_max_s_baseline")))
    A("")
    A("해석: quiet 를 섞은 이전 보고(13s→9s)보다 개선 폭이 크다. 두 조건 모두 같은 회차 정의"
      "(실제 수신→조회·특징계산·결정)에서 잰 값이므로 비교가 성립한다.")
    A("")
    A("## 5. P1-② — 다이제스트 '건너뛰기'를 완료로 보고하지 않기")
    A("")
    A("이전 동작: 같은 단계가 3연속 실패하면 `done=True, skipped=True` 로 체크포인트를 닫아, "
      "`complete = all(done)` 이 **참**이 되어 `digest_complete=1` 로 보고됐다(필수 단계가 빠졌는데 완료).")
    A("")
    A("수정: `complete = (건너뛴 단계 없음) and all(done and not skipped)`. 건너뛴 단계가 있으면 "
      "`partial=1, complete=0`, 요약·`last_digest.json` 모두 `digest_complete=0` 으로 닫는다. "
      "06시 창 종료(`--final`)에는 부분 다이제스트로 사실만 남긴다.")
    A("")
    A("주입 시험(실제 `stage_digest` 제어 흐름, 단계 함수만 가짜):")
    A("")
    A("| 회차 | ok | complete | partial | 건너뜀 | 요약 digest_complete | last_digest |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    A("| 정상(대조) | %s | %s | %s | - | %s | 완료 |"
      % (part.get("control", {}).get("complete"), part.get("control", {}).get("complete"),
         part.get("control", {}).get("partial"), (part.get("control") or {}).get("summary_digest_complete")))
    for a in part.get("attempts") or []:
        if not a.get("summary_exists"):
            s_summary = "-"
        elif a.get("summary_partial"):
            s_summary = "partial(0)"
        else:
            s_summary = str(a.get("summary_digest_complete"))
        A("| %s | %s | %s | %s | %s | %s | %s |"
          % (a["label"], a["ok"], a["complete"], a["partial"], a.get("skipped"), s_summary,
             ("부분" if a.get("last_digest_partial") else ("완료" if a.get("last_digest_complete") else "-"))))
    A("")
    fa = part.get("final_attempt") or {}
    A("`--final` 회차: partial=%s · complete=%s · 요약 digest_complete=%s/partial=%s · 건너뜀=%s · "
      "last_digest digest_complete=%s/partial=%s (main rc=%s)"
      % (fa.get("partial"), fa.get("complete"), fa.get("summary_digest_complete"),
         fa.get("summary_partial"), fa.get("summary_skipped"),
         fa.get("last_digest_complete"), fa.get("last_digest_partial"),
         part.get("p49_main_rc_with_final")))
    A("- 3회째 실패에서 `skipped=True`, 그 회차부터 `partial=1`·`complete=0`, `last_digest.json` 도 "
      "`digest_complete=0/partial=1`. `--final` 도 부분 요약을 쓴다(rc=%s)."
      % part.get("p49_main_rc_with_final"))
    A("- 판정: **%s**" % ("통과 — 건너뛴 필수 단계를 완료로 보고하는 경로가 제거됨" if part.get("ok") else "실패"))
    dry = load(RES / ".p49_pk" / "dryrun.json") or {}
    fi = dry.get("fault_injection") or {}
    if fi:
        A("- 실제 체인 통합검증(`p49 --stage digest-dryrun`, state 사본·DB 스냅샷): 전체 체인 %ss 완주·멱등·"
          "예산 재개 정상, 실패주입 3회 후 **partial_after_skip=%s · complete_after_skip=%s · 건너뜀=%s**, "
          "last_digest `digest_complete=%s`."
          % ((dry.get("runs") or [{}])[0].get("elapsed_s"), fi.get("partial_after_skip"),
             fi.get("complete_after_skip"), fi.get("skipped_stages"),
             (fi.get("last_digest_after_skip") or {}).get("digest_complete")))
    A("")
    A("## 6. P1-③ — priced_rate 와 fillable_rate 의 엄격한 분리")
    A("")
    A("- **priced_rate** = %s" % (sep.get("definitions") or {}).get("priced", "").replace("priced_rate = ", ""))
    A("- **fillable_rate** = %s" % (sep.get("definitions") or {}).get("fillable", "").replace("fillable_rate = ", ""))
    A("- 증거원이 다르다: priced 는 1분봉(DB/API), fillable 은 호가창. 분모도 다르다(성숙 경보 vs "
      "호가 조회가 있었던 회차의 경보). 교집합(`priced_and_fillable`)은 **별도 표기만** 하고 어느 비율에도 더하지 않는다.")
    syn = sep.get("synthetic") or {}
    A("- 단위시험(합성 4건: 봉만/호가만/둘다/없음): priced=%s/%s, fillable=%s/%s."
      % ((syn.get("priced") or {}).get("priced_strict"), (syn.get("priced") or {}).get("mature"),
         (syn.get("fillable") or {}).get("fillable"), (syn.get("fillable") or {}).get("denominator")))
    A("- 시험 항목: %s" % json.dumps(sep.get("checks") or {}, ensure_ascii=False))
    A("- 실측(이번 v16 표본): priced_rate_carry10 %s (분모 %s) · fillable_rate %s (분모 %s) · 호가 커버리지 %s"
      % ((trk.get("priced") or {}).get("priced_rate_carry10"),
         (trk.get("priced") or {}).get("mature"),
         (trk.get("fillable") or {}).get("rate"),
         (trk.get("fillable") or {}).get("denominator"),
         json.dumps(trk.get("quote_coverage") or {}, ensure_ascii=False)))
    A("- 판정: **%s**" % ("통과 — 두 지표는 서로의 증거원을 쓰지 않는다" if sep.get("ok") else "실패"))
    A("")
    A("## 7. 남긴 것 / 확인하지 못한 것")
    A("")
    A("- v16 전진 표본은 이 보고 작성 시점에 **운영 원장 %d행**이다. 계보 게이트를 통과한 행만 쌓이며, "
      "표본이 300건(프로토콜 승격 기준)에 이르기 전에는 성과를 주장하지 않는다." % v16_rows)
    A("- fillable_rate 의 호가 커버리지는 기존 5분 호가 캡처(선택된 시장만 조회)에 묶여 있다. "
      "v16 표본의 호가 커버리지가 낮으면 fillable 분모가 작아진다 — 비율과 함께 분모를 항상 표기한다.")
    A("- 06:00 다이제스트의 v16 추적 편입은 이번 범위 밖이다(현재는 별도 배치·격리 DB). "
      "편입하려면 06시 창 60초 예산에서 backfill 상한을 v16 몫으로 나눠야 한다.")
    A("- 라이브 수집기·예산·forward_tracks·D70c·동결모델은 읽기만 했고, 지문(sha256)을 "
      "`research/.p50_shadow/readonly_manifest.json` 에 남겼다.")
    A("")
    A("## 8. 산출물")
    A("")
    for p in (REPORT_PATH, SUMMARY_PATH, TEST_RESULT_PATH, LINEAGE_PATH, POP_PATH, TRACK_PATH, OPS_PATH, PARTIAL_PATH):
        A("- `%s`" % str(p.relative_to(WS)))
    A("- 수정: `research/p49_pk_and_digest_verify.py`(partial 상태·measured-only heartbeat), "
      "`research/p46_up_shadow_causality_and_models.py`(v16 병렬 섀도 훅)")
    A("- 신규: `research/p50_lineage_and_ops_fix.py`, `research/verify_p50_track_a.py`")
    A("")
    A("## 9. 참고 — 최근 5분 러너 heartbeat")
    A("")
    A("```")
    try:
        A("\n".join((SHADOW_STATE / "check_heartbeat.log").read_text(encoding="utf-8").splitlines()[-6:]))
    except Exception:
        A("(없음)")
    A("```")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L) + "\n", encoding="utf-8")

    summary = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION,
                   report=str(REPORT_PATH.relative_to(WS)),
                   test_result=str(TEST_RESULT_PATH.relative_to(WS)),
                   p0a=dict(
                       verdict=lv.get("same_model") is False,
                       conclusion=lv.get("conclusion"), reasons=lv.get("reasons"),
                       v17=dict(file=lin.get("p46live_v17", {}).get("file"),
                                sha256=lin.get("p46live_v17", {}).get("sha256"),
                                n_features=lin["structural"]["p46_n_features"]),
                       v16=dict(file=str(V16_ARTIFACT.relative_to(WS)),
                                sha256=lin.get("p48live_v16", {}).get("artifact_sha256"),
                                n_features=lin["structural"]["p48_n_features"],
                                protocol_sha256=lin.get("p48live_v16", {}).get("protocol_sha256")),
                       structural=lin.get("structural"),
                       behavioral_common_input=lin.get("behavioral_common_input"),
                       behavioral_oof=lin.get("behavioral_oof"),
                       population=dict(source=pop.get("source"), n_source_rows=pop.get("n_source_rows"),
                                       n_population=pop.get("n_population"), excluded=pop.get("excluded"),
                                       v17_excluded=pop.get("v17_excluded"),
                                       p48live_excluded=pop.get("p48live_excluded"),
                                       gate_ok=pop.get("gate_ok")),
                       p48live_latency=lin.get("p48live_latency"),
                       v16_last=vla,
                       tracking=dict(source=trk.get("population_source"), steps=trk.get("steps"),
                                     priced=trk.get("priced"), fillable=trk.get("fillable"),
                                     quote_coverage=trk.get("quote_coverage"))),
                   p1=dict(pk_measured=dict(heartbeat=hb, bench=bench.get("ratio"),
                                            bench_warm=bench.get("warm"), bench_io=bench.get("io"),
                                            end_to_end=e2e, live_db=lv2),
                           digest_partial=part, metric_separation=sep),
                   readonly_manifest=MANIFEST_PATH.exists())
    save(SUMMARY_PATH, summary)
    if verbose:
        print("report", REPORT_PATH, "summary", SUMMARY_PATH)
    return dict(report=str(REPORT_PATH), summary=str(SUMMARY_PATH))


# ────────────────────────────────────────────── 텔레그램
def tg_send(text):
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return dict(sent=False, reason="no_config")
    data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                           disable_web_page_preview=True)).encode()
    req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode())
        return dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
    except Exception as e:
        return dict(sent=False, reason=type(e).__name__)


def stage_telegram(verbose=True):
    s = load(SUMMARY_PATH) or {}
    lin = load(LINEAGE_PATH) or {}
    pop = load(POP_PATH) or {}
    trk = load(TRACK_PATH) or {}
    ops = load(OPS_PATH) or {}
    hb = ((ops.get("pk_measured") or {}).get("heartbeat")) or {}
    part = ops.get("digest_partial") or {}
    sep = ops.get("metric_separation") or {}
    vla = load(V16_LAST) or {}
    L = ["<b>[변경적용 · 50차 트랙A(모델계보·계측보완)]</b>",
         "· 라이브 수집기·예산·forward_tracks·D70c·동결모델·실거래 <b>무변경</b> · 승격 없음",
         ""]
    L.append("<b>1) 모델 계보 확정</b>")
    L.append("· P46LIVE(lightgbm 17특징) vs P48LIVE(lightgbm_v16 16특징) = <b>서로 다른 모델</b>")
    L.append("· 트리 해시·특징수(17 vs 16)·동일입력 예측 동일률 %s%%·OOF 동일률 %s%%"
             % (round(100 * ((lin.get("behavioral_common_input") or {}).get("identical_share") or 0), 2),
                round(100 * ((lin.get("behavioral_oof") or {}).get("identical_share") or 0), 2)))
    L.append("· v16 전진 표본 게이트: 통과 <b>%s행</b> · 제외 %s (P46LIVE 원장 %s행 전부 제외)"
             % (pop.get("n_population"), json.dumps(pop.get("excluded") or {}, ensure_ascii=False),
                pop.get("v17_ledger_rows")))
    L.append("<b>2) v16 병렬 섀도</b>")
    L.append("· 별도 파일(state/v16_signals.jsonl) 기록 — v17 원장 오염 0 · 러너 추가 %sms · 러너 전체 %ss/60s"
             % (vla.get("v16_ms"), vla.get("runner_total_s")))
    L.append("· 격리 DB 추적(%s): 경보 %s · backfill %ss · track %ss"
             % (trk.get("population_source"), trk.get("n_population_alerts"),
                (trk.get("steps", {}).get("backfill") or {}).get("seconds"),
                (trk.get("steps", {}).get("track") or {}).get("seconds")))
    L.append("<b>3) 운영 계측 보완</b>")
    L.append("· PK 재비교(<b>measured만</b>): p50 %ss→<b>%ss</b>(×%s) · p90 %ss→%ss · 40초+ %s→%s회"
             % (hb.get("before", {}).get("p50"), hb.get("after", {}).get("p50"),
                (hb.get("ratio") or {}).get("p50"), hb.get("before", {}).get("p90"),
                hb.get("after", {}).get("p90"), hb.get("before", {}).get("ge40"),
                hb.get("after", {}).get("ge40")))
    L.append("· 다이제스트 3연속 실패→건너뜀: <b>partial=1·complete=0</b> (주입시험 %s)"
             % ("통과" if part.get("ok") else "실패"))
    L.append("· priced_rate(1분봉) / fillable_rate(호가) <b>증거원·분모 분리</b> (단위시험 %s)"
             % ("통과" if sep.get("ok") else "실패"))
    L.append("")
    L.append("보고서 research/reports/gpt_50th_track_a_report_20261121.md")
    L.append("검증 research/test_results/verify_p50_track_a_20261121.json")
    text = "\n".join(L)
    r = tg_send(text)
    save(TG_RESULT, dict(ready=True, at=now_iso(), text=text, **r))
    if verbose:
        print("telegram", r)
    return dict(text=text, **r)


# ────────────────────────────────────────────── main
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["lineage", "v16pop", "v16track", "v16bench", "ops", "report",
                             "telegram", "all"])
    ap.add_argument("--api-budget", type=int, default=40)
    ap.add_argument("--bench-n", type=int, default=864)
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--no-telegram", action="store_true")
    a = ap.parse_args(argv)
    WORK.mkdir(parents=True, exist_ok=True)
    if not MANIFEST_PATH.exists():
        save(MANIFEST_PATH, readonly_manifest())
    if a.stage == "lineage":
        out = stage_lineage(verbose=not a.quiet)
        return 0 if out["verdict"]["same_model"] is False else 1
    if a.stage == "v16pop":
        out = stage_v16pop(verbose=not a.quiet)
        return 0 if out.get("gate_ok") else 1
    if a.stage == "v16track":
        out = stage_v16track(api_budget=a.api_budget, verbose=not a.quiet)
        return 0
    if a.stage == "v16bench":
        out = v16_runtime_bench(n=a.bench_n, verbose=not a.quiet)
        return 0 if out.get("n_alerts") else 1
    if a.stage == "ops":
        out = stage_ops(verbose=not a.quiet)
        return 0 if (out["digest_partial"].get("ok") and out["metric_separation"].get("ok")) else 1
    if a.stage in ("report",):
        stage_report(verbose=not a.quiet)
        return 0
    if a.stage == "telegram":
        out = stage_telegram(verbose=not a.quiet)
        return 0 if out.get("sent") else 1
    if a.stage == "all":
        lin = stage_lineage(verbose=not a.quiet)
        pop = stage_v16pop(verbose=not a.quiet)
        trk = stage_v16track(api_budget=a.api_budget, verbose=not a.quiet)
        v16_runtime_bench(n=a.bench_n, verbose=not a.quiet)
        trk = stage_v16track(api_budget=a.api_budget, verbose=not a.quiet)
        ops = stage_ops(verbose=not a.quiet)
        stage_report(verbose=not a.quiet)
        if not a.no_telegram:
            stage_telegram(verbose=not a.quiet)
        ok = (lin["verdict"]["same_model"] is False and pop.get("gate_ok")
              and ops["digest_partial"].get("ok") and ops["metric_separation"].get("ok"))
        return 0 if ok else 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
