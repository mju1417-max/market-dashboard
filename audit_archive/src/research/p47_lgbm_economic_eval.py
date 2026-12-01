#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p47_lgbm_economic_eval.py — GPT 47차 우선지시
(실전형 LightGBM 경제성 검증 · K 사후선택 감사 · 사전고정 문턱/예산 순차평가)

격리 연구 전용. 라이브 수집기·예산·forward_tracks·D70c·모의투자·실거래 코드는
**일절 수정하지 않는다**. 읽기는 전부 `mode=ro`, 쓰기는 `research/.p47_shadow/` 와
지정 산출물(보고서·백데이터·테스트결과)뿐이다.

단계
  audit       p45/p46 의 K=3/10/30 이 '전체기간 사후 Top-K' 인지 코드·실측으로 확정
  protocol    진입 문턱·경보 예산·비용·슬리피지·CI 정의를 **평가 전에** 고정(해시 기록)
  ab          f_market_med60 A/B — (A) 결정시점 수신가능 정보로 재계산, (B) 제외 재학습
  sequential  회차별 순차 판단만으로 경제성 평가(3모델 × 문턱 × 예산 × 비용 × 슬리피지)
  bias        수신 미확인 행 분리와 평가가능 표본의 선택편향
  prospective 신규 미래 경보(수신정렬 러너) 최신 분까지 상태·성숙도
  boundary    라이브 코드 무변경 증거
  report      보고서(.md) + 백데이터(.json)

사용
  python3 research/p47_lgbm_economic_eval.py --stage audit
  python3 research/p47_lgbm_economic_eval.py --stage protocol
  python3 research/p47_lgbm_economic_eval.py --stage ab
  python3 research/p47_lgbm_economic_eval.py --stage sequential
  python3 research/p47_lgbm_economic_eval.py --stage report
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import math
import re
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
UP_STATE = SA / "📈-업비트-모의투자-분석" / "state"
UP_DB = UP_STATE / "upbit_1m.db"
SHADOW_ACTION = SA / "🔬-up-shadow-수신정렬-연구"
P45 = RES / ".p45_shadow"
P46 = RES / ".p46_shadow"
P47 = RES / ".p47_shadow"

P46_SCRIPT = RES / "p46_up_shadow_causality_and_models.py"
P45_SCRIPT = RES / "p45_up_shadow_pipeline.py"
P46_DB = P46 / "p46_shadow.db"
MATS = P45 / "up_mats.npz"
OOF_FULL = P45 / "oof.npz"
OOF_USED = P45 / "oof_used.npz"
FOLD_MODELS = P45 / "fold_models.pkl"
PANEL_EVAL = P45 / "panel_eval.json"

PROTOCOL_PATH = P47 / "protocol_p47.json"
AUDIT_PATH = P47 / "audit.json"
AB_PATH = P47 / "ab.npz"
SEQ_PATH = P47 / "sequential.json"
BIAS_PATH = P47 / "bias.json"
PROSP_PATH = P47 / "prospective.json"
BOUNDARY_PATH = P47 / "boundary.json"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_47th_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_47th_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p47_20261121.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
            "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
            "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10", "f_market_med60",
            "f_log_tv_60m"]
XS_NAME = "f_market_med60"
XS_IDX = FEATURES.index(XS_NAME)
FEATURES16 = [f for f in FEATURES if f != XS_NAME]

HORIZON = 60
SURGE = 0.05
MIN_PRICE = 10.0
TP_PCT, SL_PCT = 5.0, -3.0
COOLDOWN_S = HORIZON * 60
FOLDS = (0.40, 0.60, 0.80, 1.00)   # p45 그대로
PURGE_MIN, EMBARGO_MIN = 60, 30
SEED = 45
BOOT_SEED = 47
BOOT_N = 4000

MODEL_NAMES = ("rule", "logistic", "lightgbm")


# ────────────────────────────────────────────── 공통
def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha1_text(s):
    return hashlib.sha1(str(s).encode("utf-8")).hexdigest()


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    return str(p)


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def med(v):
    v = [x for x in v if x is not None]
    return float(np.median(v)) if v else None


def pctl(v, q):
    v = [x for x in v if x is not None]
    return float(np.percentile(v, q * 100)) if v else None


def r(x, n=4):
    return None if x is None else round(float(x), n)


def connect_ro(path=UP_DB):
    return sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)


def shadow_ro(path=P46_DB):
    return sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)


# ────────────────────────────────────────────── 패널 · 모델 입력
def load_panel():
    zf = np.load(OOF_FULL, allow_pickle=True)
    zu = np.load(OOF_USED, allow_pickle=True)
    z = np.load(MATS, allow_pickle=False)
    used = zu["used_mask"].astype(bool)
    return dict(X_full=zf["X"], y_full=zf["y"].astype(np.int64), cens_full=zf["censored"].astype(bool),
                ridx_full=zf["ridx"].astype(np.int64), rounds=zf["rounds"].astype(np.int64),
                cols=zf["cols"].astype(np.int64), markets=[str(x) for x in zf["markets"]],
                used=used, oof=zu["oof"], y=zu["y"].astype(int), as_of=zu["as_of"].astype(np.int64),
                syms=zu["syms"].astype(np.int64), ridx=zu["ridx"].astype(np.int64),
                mats=dict(close=z["close"], high=z["high"], low=z["low"], vol=z["vol"], lo=int(z["lo"])))


def receipt_map(lo=None):
    d = connect_ro()
    q = "select market, bar_ts, received_at from bar_receipts"
    if lo:
        q += " where bar_ts>=%d" % int(lo)
    out = {(m, int(b)): int(t) for m, b, t in d.execute(q)}
    d.close()
    return out


def fold_masks(ridx, rounds):
    N = len(rounds)
    purge = PURGE_MIN // 5
    emb = EMBARGO_MIN // 5
    masks = []
    for i in range(len(FOLDS) - 1):
        lo_f = int(N * FOLDS[i])
        hi_f = int(N * FOLDS[i + 1])
        masks.append(dict(fold=i + 1, train=ridx < (lo_f - purge - emb),
                          test=(ridx >= lo_f) & (ridx < hi_f),
                          lo_round=lo_f, hi_round=hi_f))
    return masks


def _train_models(Xtr, ytr, Xte, seed=SEED):
    """p45 `_train_models` 와 동일 하이퍼파라미터·음성 샘플링(재현)."""
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    import lightgbm as lgb
    md = np.nanmedian(Xtr, axis=0)
    md = np.where(np.isfinite(md), md, 0.0)
    A = np.where(np.isfinite(Xtr), Xtr, md[None, :])
    B = np.where(np.isfinite(Xte), Xte, md[None, :])
    pos = int(ytr.sum())
    neg = np.where(ytr == 0)[0]
    keep = min(1.0, (8 * max(pos, 1)) / max(len(neg), 1))
    sel = neg[::max(1, int(round(1 / keep)))] if keep < 1 else neg
    idx = np.concatenate([np.where(ytr == 1)[0], sel])
    sc = StandardScaler().fit(A[idx])
    lg = LogisticRegression(max_iter=2000, C=1.0, n_jobs=1).fit(sc.transform(A[idx]), ytr[idx])
    gb = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                            subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=seed,
                            n_jobs=2, verbose=-1).fit(A[idx], ytr[idx])
    return dict(lg=lg, gb=gb, sc=sc, med=md,
                p_lg=lg.predict_proba(sc.transform(B))[:, 1], p_gb=gb.predict_proba(B)[:, 1])


# ────────────────────────────────────────────── 거래(진입은 결정 이후 가격만)
def trade_gross(close, high, low, vol, s, entry_col, horizon=HORIZON):
    """entry_col 봉 **종가** 진입. 이후 봉에서 +5%/-3%/만기. 비용 제외 총손익."""
    n = close.shape[1]
    if entry_col >= n or not np.isfinite(close[s, entry_col]) or not np.isfinite(vol[s, entry_col]) \
            or vol[s, entry_col] <= 0:
        return dict(no_fill=True, gross_pct=None, mae_pct=None, exit_reason="no_fill",
                    hold_min=None, exit_col=None, entry_px=None, exit_px=None)
    entry = float(close[s, entry_col])
    tgt, stp = entry * (1 + TP_PCT / 100.0), entry * (1 + SL_PCT / 100.0)
    exit_px, reason, mae, k_exit = None, None, 0.0, None
    for k in range(entry_col + 1, min(entry_col + horizon + 1, n)):
        if not np.isfinite(high[s, k]):
            continue
        mae = min(mae, (float(low[s, k]) / entry - 1.0) * 100.0)
        if low[s, k] <= stp:                 # 동시 도달은 보수적으로 손절
            exit_px, reason, k_exit = stp, "stop", k
            break
        if high[s, k] >= tgt:
            exit_px, reason, k_exit = tgt, "target", k
            break
    if exit_px is None:
        k = min(entry_col + horizon, n - 1)
        if not np.isfinite(close[s, k]):
            return dict(no_fill=True, gross_pct=None, mae_pct=None, exit_reason="no_exit_bar",
                        hold_min=None, exit_col=None, entry_px=entry, exit_px=None)
        exit_px, reason, k_exit = float(close[s, k]), "timeout", k
    return dict(no_fill=False, gross_pct=round((exit_px / entry - 1.0) * 100.0, 6),
                mae_pct=round(mae, 6), exit_reason=reason, hold_min=int(max(1, k_exit - entry_col)),
                exit_col=int(k_exit), entry_px=entry, exit_px=round(float(exit_px), 8))


def first_close_after(lo, decision_at):
    """결정 시각 **보다 늦게 마감**되는 첫 봉의 열 인덱스(entry_at > decision_at)."""
    j = int((decision_at - lo) // 60)
    while lo + 60 * (j + 1) <= decision_at:
        j += 1
    return j


# ────────────────────────────────────────────── 순차 선택기(회차별, 미래 미참조)
def seq_select(order_rounds, rows_by_round, scores, syms, thr, K, cooldown=COOLDOWN_S, daily_cap=None):
    """시간 오름차순 회차 루프. 같은 종목 60분 쿨다운. 회차당 최대 K건(선택: 일일 상한).

    `last[sym]` 은 **이전 회차**의 알림 시각만 담는다(미래 회차는 아직 보지 않는다).
    """
    alerts, last, per_day = [], {}, collections.Counter()
    for t in order_rounds:
        day = int((t + 9 * 3600) // 86400)
        if daily_cap is not None and per_day[day] >= daily_cap:
            continue
        cand = [i for i in rows_by_round[t] if np.isfinite(scores[i]) and scores[i] >= thr]
        cand.sort(key=lambda i: (-float(scores[i]), int(i)))
        n = 0
        for i in cand:
            s = int(syms[i])
            if s in last and t - last[s] < cooldown:
                continue
            last[s] = t
            alerts.append(int(i))
            per_day[day] += 1
            n += 1
            if n >= K or (daily_cap is not None and per_day[day] >= daily_cap):
                break
    return alerts


# ────────────────────────────────────────────── 성과 지표
def boot_ci(vals, seed=BOOT_SEED, n=BOOT_N):
    v = np.asarray([x for x in vals if x is not None], dtype=float)
    if len(v) < 2:
        return None, None
    rng = np.random.default_rng(seed)
    means = np.empty(n, dtype=float)
    step = 500
    for a in range(0, n, step):
        b = min(n, a + step)
        idx = rng.integers(0, len(v), (b - a, len(v)))
        means[a:b] = v[idx].mean(axis=1)
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


def ap_score(y, s):
    y = np.asarray(y).astype(int)
    s = np.asarray(s, dtype=float)
    ok = np.isfinite(s)
    y, s = y[ok], s[ok]
    if y.sum() == 0 or y.sum() == len(y):
        return None
    order = np.argsort(-s, kind="stable")
    ys = y[order]
    prec = np.cumsum(ys) / np.arange(1, len(ys) + 1)
    return float(np.sum(prec[ys == 1]) / y.sum())


def economics(alert_rows, ds, fee_pct, slip_pct):
    """alert_rows: dict list(entry/exit 시각, gross 등). 비용·슬리피지 차감 순손익·MDD·CI."""
    tot = dict(alerts=len(alert_rows))
    nets, exits, holds, entry_delay, symbols = [], collections.Counter(), [], [], set()
    for a in alert_rows:
        symbols.add(a["symbol"])
        exits[a["exit_reason"]] += 1
        entry_delay.append(a["entry_at"] - a["decision_at"])
        if a["no_fill"]:
            continue
        nets.append(a["gross_pct"] - fee_pct - 2.0 * slip_pct)
        if a["hold_min"] is not None:
            holds.append(a["hold_min"])
    tot["traded"] = len(nets)
    tot["no_fill"] = tot["alerts"] - len(nets)
    tot["no_fill_rate"] = r(tot["no_fill"] / max(1, tot["alerts"]))
    tot["unique_symbols"] = len(symbols)
    tot["entry_delay_median_s"] = med(entry_delay)
    tot["entry_after_decision_all"] = bool(all(x > 0 for x in entry_delay))
    drifts = [a.get("pre_entry_drift_pct") for a in alert_rows if a.get("pre_entry_drift_pct") is not None]
    tot["pre_entry_drift_median_pct"] = r(np.median(drifts)) if drifts else None
    tot["hold_median_min"] = med(holds)
    tot["stop_rate"] = r(exits["stop"] / max(1, tot["alerts"]))
    tot["target_rate"] = r(exits["target"] / max(1, tot["alerts"]))
    tot["timeout_rate"] = r(exits["timeout"] / max(1, tot["alerts"]))
    tot["exit_mix"] = dict(exits)
    if not nets:
        tot.update(net_mean_pct=None, net_total_pct=None, win_rate=None, mdd_pct=None, ci95=None)
        return tot
    v = np.array(nets, dtype=float)
    tot["net_mean_pct"] = r(float(v.mean()))
    tot["net_median_pct"] = r(float(np.median(v)))
    tot["net_total_pct"] = r(float(v.sum()))
    tot["win_rate"] = r(float((v > 0).mean()))
    tot["gross_mean_pct"] = r(float(np.mean([a["gross_pct"] for a in alert_rows if not a["no_fill"]])))
    # MDD: 청산시각 순 누적
    seq = sorted([a for a in alert_rows if not a["no_fill"]],
                 key=lambda a: (a["exit_at"] or a["entry_at"], a["decision_at"]))
    eq = peak = 0.0
    mdd = 0.0
    for a in seq:
        eq += a["gross_pct"] - fee_pct - 2.0 * slip_pct
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
    tot["mdd_pct"] = r(mdd)
    lo, hi = boot_ci(v)
    tot["ci95"] = [r(lo), r(hi)] if lo is not None else None
    tot["cost"] = dict(fee_pct=fee_pct, slip_pct_per_side=slip_pct)
    return tot


# ────────────────────────────────────────────── 1) 감사
def stage_audit(verbose=True):
    src = P46_SCRIPT.read_text(encoding="utf-8").splitlines()
    lines = []
    for n, t in enumerate(src, 1):
        if re.search(r"order_all = np\.argsort|def selected\(|if len\(out\) >= K|K_main = max\(1, int\(round\(61|budgets = sorted|sel_local = selected\(order_all", t):
            lines.append(dict(line=n, text=t.strip()))
    out = dict(generated_at=now_iso(), file=str(P46_SCRIPT.relative_to(WS)),
               script_sha1=sha1_file(P46_SCRIPT), key_lines=lines)

    ds = load_panel()
    used = ds["used"]
    markets = ds["markets"]
    syms = ds["syms"]
    as_of = ds["as_of"]
    ridx = ds["ridx"]
    cols = ds["cols"]
    zf_ridx_full = ds["ridx_full"]
    rec = receipt_map(lo=int(as_of.min()) - 3600)
    has = np.zeros(len(as_of), dtype=bool)
    first = np.zeros(len(as_of), dtype=np.int64)
    for i in range(len(as_of)):
        rr = rec.get((markets[int(syms[i])], int(as_of[i]) - 60))
        if rr is not None:
            has[i] = True
            first[i] = rr
    idx_al = np.where(has)[0]
    out["aligned_sample"] = dict(rows=int(len(idx_al)), rounds=int(len(np.unique(as_of[idx_al]))),
                                 positives=int(ds["y"][idx_al].sum()),
                                 window=[iso(as_of[idx_al].min()), iso(as_of[idx_al].max())])
    K_main = max(1, int(round(61 * len(idx_al) / len(as_of))))
    out["K_main_formula"] = dict(expr="max(1, int(round(61 * len(idx_al) / n)))", value=int(K_main),
                                 note="p45 K=61(전체 규칙 알림 수)을 수신정렬 표본 비율로 축소한 값")

    # 실측: score-order(=p46 구현) vs time-order
    emp = {}
    for name, j in (("rule", 0), ("logistic", 1), ("lightgbm", 2)):
        s = ds["oof"][:, j]
        order_all = np.argsort(-s[idx_al], kind="stable")
        blk = {}
        for K in (3, 10, 30):
            # p46 그대로: 점수 순서로 K건, 종목당 60분 쿨다운
            last, sel = {}, []
            for x in order_all:
                i = int(idx_al[x])
                sy = int(syms[i])
                t = int(as_of[i])
                if sy in last and t - last[sy] < COOLDOWN_S:
                    continue
                last[sy] = t
                sel.append(i)
                if len(sel) >= K:
                    break
            rounds_hit = sorted({int(as_of[i]) for i in sel})
            blk["K_%d" % K] = dict(alerts=len(sel), distinct_rounds=len(rounds_hit),
                                   span=[iso(min(as_of[i] for i in sel)), iso(max(as_of[i] for i in sel))] if sel else None,
                                   rounds_share=r(len(rounds_hit) / max(1, len(np.unique(as_of[idx_al])))),
                                   max_alerts_in_one_round=max(collections.Counter(int(as_of[i]) for i in sel).values()) if sel else 0,
                                   precision=r(float(ds["y"][sel].mean())) if sel else None,
                                   positives=int(ds["y"][sel].sum()) if sel else 0)
            # 같은 K 를 '시간 순서'로 뽑았을 때와의 차집합 = 미래 알림이 밀어낸 건수
            last2, sel_t = {}, []
            for t in sorted({int(as_of[i]) for i in idx_al}):
                cand = sorted([i for i in idx_al if int(as_of[i]) == t], key=lambda i: (-float(s[i]), i))
                for i in cand:
                    sy = int(syms[i])
                    if sy in last2 and t - last2[sy] < COOLDOWN_S:
                        continue
                    last2[sy] = t
                    sel_t.append(int(i))
                    break
            first_by_sym = {}
            for t in sorted({int(as_of[i]) for i in idx_al}):
                for i in idx_al:
                    if int(as_of[i]) == t:
                        first_by_sym.setdefault(int(syms[i]), int(t))
            pushed = [i for i in sel if first_by_sym.get(int(syms[i])) != int(as_of[i])]
            blk["K_%d" % K]["alerts_not_symbol_first_alert"] = len(pushed)
            blk["K_%d" % K]["examples"] = [
                dict(symbol=markets[int(syms[i])], selected_at=iso(as_of[i]),
                     earlier_alert_at=iso(first_by_sym[int(syms[i])])) for i in pushed[:3]]
        emp[name] = blk
    out["empirical"] = emp
    out["verdict"] = dict(
        kind="global_posthoc_topk",
        statement=("p46 `stage_models` 는 `np.argsort(-score[idx_al])` 로 **전체 평가기간** 점수를 정렬한 뒤 "
                   "`selected()` 가 누적 K건에서 멈춘다. 회차별 상위 K 가 아니다. 따라서 K=3/10/30 의 "
                   "정밀도·순손익은 '전체기간 사후 선택' 결과이며 실시간 전진 성적으로 표시할 수 없다."),
        also_p45=("p45 K=61 도 같은 구조다(전체 규칙 이진 알림 61건 = 기간 전체 예산). "
                  "따라서 p45 K=61 +0.74%/건(lightgbm) 도 실시간 기대수익이 아니다."),
        future_leak=("점수 순서로 쿨다운을 적용하면 같은 종목의 **더 이른** 알림이 **더 늦은** 알림의 높은 점수 때문에 "
                     "탈락한다. 그 탈락은 실시간에 재현할 수 없다(미래 정보 사용)."),
        rountable=("p46 `stage_live` 러너 자체는 회차별 순차 선택(top_k=3/모델)이다 — 연구 백테스트와 러너가 "
                   "서로 다른 규칙을 썼다."))
    save(AUDIT_PATH, out)
    if verbose:
        print(json.dumps({k: v for k, v in out.items() if k != "empirical"}, ensure_ascii=False, indent=1))
        for m, b in emp.items():
            print(m, {k: {kk: vv for kk, vv in v.items() if kk in ("alerts", "distinct_rounds",
                                                                  "max_alerts_in_one_round",
                                                                  "alerts_not_symbol_first_alert")}
                      for k, v in b.items()})
    return out


# ────────────────────────────────────────────── 2) 사전 고정 프로토콜
def warmup_cut(ds, frac=0.20):
    rounds = np.unique(ds["as_of"])
    n = len(rounds)
    lo_i, hi_i = 0, int(n * frac)
    return rounds, rounds[lo_i:hi_i], rounds[hi_i:]


def stage_protocol(force=False, verbose=True):
    if PROTOCOL_PATH.exists() and not force:
        p = load(PROTOCOL_PATH)
        if verbose:
            print("protocol already frozen at", p.get("frozen_at"), "sha256=", p.get("sha256"))
        return p
    ds = load_panel()
    rounds, warm, ev = warmup_cut(ds, 0.20)
    rows_by_round = collections.defaultdict(list)
    for i, t in enumerate(ds["as_of"]):
        rows_by_round[int(t)].append(i)
    ridx = ds["ridx"]
    purge_n = PURGE_MIN // 5
    ev_clean = ev[purge_n:]      # 워밍업 직후 60분은 라벨 겹침 제거

    def rate_for(model_j, thr, K, daily_cap=None, rds=None):
        sel = seq_select(rds or warm, rows_by_round, ds["oof"][:, model_j], ds["syms"], thr, K,
                         daily_cap=daily_cap)
        return len(sel) / max(1, len(rds or warm)), len(sel)

    rule_rate, rule_n = rate_for(0, 1.0, 10 ** 9)
    warm_days = max(1.0, len(warm) * 5.0 / 1440.0)
    daily_cap = max(1, int(round(rule_n / warm_days)))
    proto = dict(
        version="p47-eco/1.0.0",
        frozen_at=now_iso(),
        purpose="GPT 47차 — 실전형 LightGBM 경제성: 사전 고정 문턱·예산 순차 Shadow 평가",
        samples=dict(
            S1="p45 재현 OOF 패널(수신 미확인 행 포함) · 결정=봉마감 · 회차별 순차",
            S2="수신이 확인된 행만(결정=실수신 시각) · 회차별 순차",
            S3="신규 미래 경보(수신정렬 러너) 최신 분까지"),
        warmup=dict(frac=0.20, rounds=int(len(warm)), window=[iso(warm[0]), iso(warm[-1])],
                    purge_min=PURGE_MIN, eval_rounds=int(len(ev_clean)),
                    eval_window=[iso(ev_clean[0]), iso(ev_clean[-1])],
                    note="워밍업은 문턱 고정에만 쓰고 평가에서 제외한다"),
        entry_thresholds=dict(
            fixed=dict(rule=1.0, logistic=0.30, lightgbm=0.30,
                       rule_note="규칙 점수 1.0 = zvol>=2.5 & ret5>=1.0% (생산 규칙과 동일)",
                       model_note="+5% 확률 0.30 = 표본 유병률(0.108)의 약 2.8배. 평가 전 상수로 고정"),
            off=None),
        alert_budget=dict(primary_per_round=3, sensitivity=[1, 5],
                          eq_budget_daily=int(daily_cap),
                          eq_budget_basis=("워밍업(%d회차=%.1f일)에서 규칙(문턱 1.0) 알림 %d건 → %.1f건/일. "
                                           "모델 공통 일일 상한으로 고정(동일 예산 비교)" % (
                                               len(warm), warm_days, rule_n, daily_cap)),
                          note="p46 정렬 러너와 같은 회차당 상한(모델별). 쿨다운·일일 상한이 먼저 적용된다"),
        cooldown_min=60,
        entry=dict(rule="결정 시각 이후 마감되는 첫 봉 종가(entry_at > decision_at)",
                   lag_scenarios=dict(ideal_s=0, collector_300s=300,
                                      note="300초는 p46 실측 결정지연 중앙 362초를 보수적으로 반영")),
        exit=dict(tp_pct=TP_PCT, sl_pct=SL_PCT, horizon_min=HORIZON, tie="동시 도달은 손절(보수적)"),
        costs=dict(fee_pct=[0.10, 0.20, 0.30],
                   slippage_per_side_pct=dict(x1=0.05, x2=0.10),
                   formula="net_pct = gross_pct - fee_pct - 2*slippage_per_side_pct"),
        mdd="청산 시각 순 누적 순손익의 최대 고점-저점 낙폭(%p)",
        ci95="건별 순손익 평균의 부트스트랩 95% 구간(재표본 4,000 · seed 47)",
        filters=dict(min_price_krw=MIN_PRICE, market="KRW-*"),
        ab_market_med60=dict(
            A="결정시점(decision_at)까지 수신이 확인된 종목만으로 교차단면 중앙값 재계산",
            B="f_market_med60 제외 후 동일 fold·하이퍼파라미터로 재학습",
            C="동결 모델의 기존 값(전체 패널 중앙값) — 비인과 참조"),
        selection="시간 오름차순 회차 루프 · 점수>=문턱 · 종목당 60분 쿨다운 · 회차당 최대 K",
        promotion_rule=("다음 단계 진입은 (i) 독립 미래 거래에서 비용차감 순손익이 반복적으로 양수, "
                        "(ii) 95% CI 하한 > 0, (iii) MDD가 허용 범위일 때만"),
    )
    body = json.dumps({k: v for k, v in proto.items() if k != "sha256"}, ensure_ascii=False,
                      sort_keys=True, default=str)
    proto["sha256"] = sha1_text(body)
    save(PROTOCOL_PATH, proto)
    if verbose:
        print(json.dumps(proto, ensure_ascii=False, indent=1)[:2500])
    return proto


def stage_ab(verbose=True):
    """f_market_med60 A/B/C — (C) 동결 17f, (B) 16f 재학습, (A) 수신가능 중앙값 재계산."""
    t0 = time.time()
    ds = load_panel()
    X = ds["X_full"]
    y = ds["y_full"]
    cen = ds["cens_full"]
    ridx = ds["ridx_full"]
    rounds = ds["rounds"]
    masks = fold_masks(ridx, rounds)
    oof16 = np.full((len(y), 2), np.nan, dtype=np.float64)   # logistic, lightgbm
    fold_of_row = np.zeros(len(y), dtype=np.int8)
    Xi = np.stack([X[:, FEATURES.index(f)] for f in FEATURES16], axis=1)
    fold_info = []
    for m in masks:
        tr = m["train"] & (~cen)
        te = m["test"]
        fold_of_row[te] = m["fold"]
        rr = _train_models(Xi[tr], y[tr], Xi[te])
        oof16[te, 0] = rr["p_lg"]
        oof16[te, 1] = rr["p_gb"]
        fold_info.append(dict(fold=m["fold"], train_rows=int(tr.sum()), train_pos=int(y[tr].sum()),
                              test_rows=int(te.sum())))
    used = ds["used"]
    np.savez_compressed(AB_PATH, oof16=oof16.astype(np.float32), used=used, fold_of_row=fold_of_row)

    # (A) 수신가능 중앙값 — S2 행만
    import pickle
    with open(FOLD_MODELS, "rb") as f:
        fm = pickle.load(f)
    markets = ds["markets"]
    syms = ds["syms"]
    as_of = ds["as_of"]
    cols = ds["cols"]
    rdfull = ds["ridx"]
    rec = receipt_map(lo=int(as_of.min()) - 3600)
    close = ds["mats"]["close"]
    has = np.zeros(len(as_of), dtype=bool)
    first = np.zeros(len(as_of), dtype=np.int64)
    for i in range(len(as_of)):
        rr = rec.get((markets[int(syms[i])], int(as_of[i]) - 60))
        if rr is not None:
            has[i] = True
            first[i] = rr
    idx_al = np.where(has)[0]
    col_cache = {}

    def ret60_col(j):
        if j in col_cache:
            return col_cache[j]
        if j < 60:
            v = np.full(close.shape[0], np.nan)
        else:
            a, b = close[:, j], close[:, j - 60]
            v = np.where((b > 0) & np.isfinite(a) & np.isfinite(b), a / np.where(b > 0, b, np.nan) - 1.0, np.nan)
        col_cache[j] = v
        return v

    used_rows = np.where(used)[0]
    row_pos = {int(v): k for k, v in enumerate(used_rows)}
    causal = np.full(len(idx_al), np.nan)
    cover = np.zeros(len(idx_al), dtype=np.int32)
    tot_fin = np.zeros(len(idx_al), dtype=np.int32)
    for k, i in enumerate(idx_al):
        t = int(as_of[i])
        j = int(cols[int(rdfull[i])])
        v = ret60_col(j)
        dec = int(first[i])
        vals = []
        finite = 0
        for s in range(len(markets)):
            if not np.isfinite(v[s]):
                continue
            finite += 1
            rr = rec.get((markets[s], t - 60))
            if rr is not None and rr <= dec:
                vals.append(float(v[s]))
        tot_fin[k] = finite
        cover[k] = len(vals)
        if vals:
            causal[k] = float(np.median(vals))
    # (A) 예측: 동결 fold 모델에 인과 중앙값을 대입
    pa = np.full((len(idx_al), 2), np.nan)
    for k, i in enumerate(idx_al):
        fi = int(used_rows[i])
        f_ = int(fold_of_row[fi])
        mdl = fm[f_]
        x = ds["X_full"][fi].astype(np.float64).copy()
        if np.isfinite(causal[k]):
            x[XS_IDX] = causal[k]
        A = np.where(np.isfinite(x), x, mdl["med"])
        pa[k, 0] = mdl["lg"].predict_proba(mdl["sc"].transform(A.reshape(1, -1)))[:, 1][0]
        pa[k, 1] = mdl["gb"].predict_proba(A.reshape(1, -1))[:, 1][0]
    np.savez_compressed(P47 / "ab_causal.npz", idx_al=idx_al, causal=causal, cover=cover,
                        tot_fin=tot_fin, p_causal=pa.astype(np.float64))
    out = dict(generated_at=now_iso(), runtime_s=round(time.time() - t0, 1), folds=fold_info,
               features16=FEATURES16, rows_oof16=int(np.isfinite(oof16[used, 1]).sum()),
               causal_rows=dict(n=int(len(idx_al)), cover_median=med(cover.tolist()),
                                cover_mean=r(float(cover.mean()), 2), cover_max=int(cover.max()),
                                finite_median=med(tot_fin.tolist()),
                                nan_causal=int((~np.isfinite(causal)).sum())),
               ab_file=str(AB_PATH.relative_to(WS)))
    save(P47 / "ab.json", out)
    if verbose:
        print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 3) 순차 경제성
def _round_index(ds, rows_mask=None):
    rows_by_round = collections.defaultdict(list)
    for i, t in enumerate(ds["as_of"]):
        if rows_mask is None or rows_mask[i]:
            rows_by_round[int(t)].append(i)
    return rows_by_round


def _trades_for(ds, dec_arr, bar_arr, alerts, entry_lag_s, cache):
    close, high, low, vol = ds["mats"]["close"], ds["mats"]["high"], ds["mats"]["low"], ds["mats"]["vol"]
    lo = ds["mats"]["lo"]
    out = []
    for i in alerts:
        s = int(ds["syms"][i])
        dec = int(dec_arr[i])
        dtarget = dec + entry_lag_s
        ec = first_close_after(lo, dtarget)
        if entry_lag_s == 0:
            ec = max(ec, int(ds["cols"][int(ds["ridx"][i])]) + 1)
        key = (s, ec)
        if key not in cache:
            cache[key] = trade_gross(close, high, low, vol, s, ec)
        tr = cache[key]
        entry_at = int(lo + 60 * (ec + 1))
        exit_at = entry_at + 60 * int(tr["hold_min"]) if tr["hold_min"] is not None else None
        # 결정봉 종가 대비 실제 진입가의 상승분(라벨과 체결의 간극)
        j0 = int(ds["cols"][int(ds["ridx"][i])])
        px0 = close[s, j0] if np.isfinite(close[s, j0]) else None
        drift = ((tr["entry_px"] / float(px0) - 1.0) * 100.0) if (tr["entry_px"] and px0) else None
        out.append(dict(idx=int(i), symbol=ds["markets"][s], sym_id=s, bar_ts=int(bar_arr[i]),
                        decision_at=dec, entry_at=entry_at, exit_at=exit_at,
                        entry_px=tr["entry_px"], exit_px=tr["exit_px"], exit_reason=tr["exit_reason"],
                        gross_pct=tr["gross_pct"], mae_pct=tr["mae_pct"], hold_min=tr["hold_min"],
                        pre_entry_drift_pct=drift,
                        no_fill=tr["no_fill"],
                        trading_day=int((entry_at + 9 * 3600) // 86400) if entry_at else None))
    return out


def precision_of(ds, alerts):
    if not alerts:
        return None, 0
    yy = [ds["y"][i] for i in alerts]
    return r(float(np.mean(yy))), int(sum(yy))


COST_GRID = [(fee, slip_name, slip) for fee in (0.10, 0.20, 0.30)
             for slip_name, slip in (("1x", 0.05), ("2x", 0.10))]


def stage_sequential(verbose=True):
    t0 = time.time()
    proto = load(PROTOCOL_PATH)
    if not proto:
        raise SystemExit("protocol 이 없다 — --stage protocol 먼저")
    ds = load_panel()
    rounds_all = np.unique(ds["as_of"])
    warm_n = int(len(rounds_all) * proto["warmup"]["frac"])
    purge_n = PURGE_MIN // 5
    eval_rounds = set(int(x) for x in rounds_all[warm_n + purge_n:])
    ab = np.load(AB_PATH, allow_pickle=True)
    oof16 = ab["oof16"][ds["used"]]      # 사용 행(21,044) 기준으로 정렬
    caus = np.load(P47 / "ab_causal.npz", allow_pickle=True)

    markets, syms, as_of, ridx, cols = ds["markets"], ds["syms"], ds["as_of"], ds["ridx"], ds["cols"]
    rec = receipt_map(lo=int(as_of.min()) - 3600)
    has = np.zeros(len(as_of), dtype=bool)
    first = np.zeros(len(as_of), dtype=np.int64)
    for i in range(len(as_of)):
        rr = rec.get((markets[int(syms[i])], int(as_of[i]) - 60))
        if rr is not None:
            has[i] = True
            first[i] = rr
    bar_arr = (as_of - 60).astype(np.int64)
    dec1 = as_of.astype(np.int64)                      # S1: 결정=봉마감
    dec2 = np.where(has, first, as_of + 300).astype(np.int64)   # S2: 결정=실수신 시각
    rows1 = _round_index(ds)
    rows2 = _round_index(ds, has)
    idx_al = np.where(has)[0]
    ds["y"] = ds["y"]

    def scores_for(model, variant):
        if model == "rule":
            return ds["oof"][:, 0]
        j = 1 if model == "logistic" else 2
        if variant == "v16":
            return oof16[:, j - 1]
        if variant == "causal":
            arr = np.full(len(as_of), np.nan)
            for k, i in enumerate(idx_al):
                arr[i] = caus["p_causal"][k, j - 1]
            return arr
        return ds["oof"][:, j]

    thr_map = proto["entry_thresholds"]
    results = dict(generated_at=now_iso(), protocol_sha256=proto["sha256"],
                   protocol_frozen_at=proto["frozen_at"], warmup_rounds=int(warm_n),
                   eval_rounds=int(len(eval_rounds)), samples={})

    def run_cell(sample, model, variant, reg, K, lag, rows_by_round, row_ok, dec_arr):
        if reg == "off":
            thr = -1e18
        else:
            thr = float(thr_map["fixed"][model])
        daily_cap = int(proto["alert_budget"]["eq_budget_daily"]) if reg == "daily" else None
        sc = scores_for(model, variant)
        order = sorted(rows_by_round)
        if sample == "S1":
            order = [t for t in order if t in eval_rounds]
        alerts = seq_select(order, rows_by_round, sc, ds["syms"], thr, K, daily_cap=daily_cap)
        alerts = [i for i in alerts if row_ok(i)]
        trs = _trades_for(ds, dec_arr, bar_arr, alerts, lag, {})
        prec, pos = precision_of(ds, alerts)
        key = "%s|%s|%s|%s|K%d|lag%d" % (sample, model, variant, reg, K, lag)
        cell = dict(key=key, sample=sample, model=model, variant=variant, threshold_regime=reg,
                    threshold=(None if reg == "off" else thr), K=K, entry_lag_s=lag,
                    daily_cap=daily_cap,
                    alerts=len(alerts), unique_symbols=len({a["symbol"] for a in trs}),
                    precision=prec, positives=pos,
                    alert_rate_per_round=r(len(alerts) / max(1, len(order))),
                    rounds_with_alert=len({a["decision_at"] for a in trs}),
                    entry_after_decision_all=bool(all(a["entry_at"] > a["decision_at"] for a in trs)),
                    costs={})
        for fee, sn, slip in COST_GRID:
            ec = economics(trs, ds, fee, slip)
            cell["costs"]["fee%.2f_%s" % (fee, sn)] = {k: v for k, v in ec.items()
                                                       if k not in ("exit_mix", "cost")}
        cell["base_0.10_1x"] = economics(trs, ds, 0.10, 0.05)
        cell["alerts_detail"] = [
            dict(symbol=a["symbol"], decision_at=iso(a["decision_at"]), entry_at=iso(a["entry_at"]),
                 exit_at=iso(a["exit_at"]) if a["exit_at"] else None, exit_reason=a["exit_reason"],
                 gross_pct=a["gross_pct"], mae_pct=a["mae_pct"], hold_min=a["hold_min"],
                 entry_px=a["entry_px"], exit_px=a["exit_px"], no_fill=a["no_fill"])
            for a in (trs if len(trs) <= 300 else trs[:300])]
        cell["alerts_n"] = len(trs)
        return cell

    # S1 그리드 (결정=봉마감)
    s1 = {}
    for model, variant in (("rule", "v17"), ("logistic", "v17"), ("lightgbm", "v17"),
                           ("logistic", "v16"), ("lightgbm", "v16")):
        for reg in ("fixed", "daily", "off"):
            for K in (1, 3, 5):
                if reg == "off" and K != 3:
                    continue
                for lname, lag in (("ideal", 0), ("lag300", 300)):
                    if lname == "lag300" and K != 3:
                        continue
                    c = run_cell("S1", model, variant, reg, K, lag, rows1, lambda i: True, dec1)
                    s1[c["key"]] = c
    results["samples"]["S1"] = s1

    # S2 그리드 (수신검증 · 실수신 결정시각 · A/B/C)
    s2 = {}
    for model, variant in (("rule", "v17"), ("logistic", "v17"), ("lightgbm", "v17"),
                           ("logistic", "causal"), ("lightgbm", "causal"),
                           ("logistic", "v16"), ("lightgbm", "v16")):
        for reg in ("fixed", "daily"):
            for K in (1, 3, 5):
                if K != 3 and reg != "fixed":
                    continue
                c = run_cell("S2", model, variant, reg, K, 0, rows2, lambda i: has[i], dec2)
                s2[c["key"]] = c
    results["samples"]["S2"] = s2
    # AP — 같은 평가행에서 특징 variant 별(경제성과 별개로 순위품질의 출처를 본다)
    ev_mask = np.array([int(t) in eval_rounds for t in as_of])
    aps = {}
    for model, variant in (("rule", "v17"), ("logistic", "v17"), ("logistic", "v16"),
                           ("lightgbm", "v17"), ("lightgbm", "v16")):
        sc = scores_for(model, variant)
        aps["%s|%s" % (model, variant)] = r(ap_score(ds["y"][ev_mask], sc[ev_mask]))
    results["ap"] = dict(rows=int(ev_mask.sum()), positives=int(ds["y"][ev_mask].sum()),
                         prevalence=r(float(ds["y"][ev_mask].mean())), values=aps)
    results["runtime_s"] = round(time.time() - t0, 1)
    save(SEQ_PATH, results)
    if verbose:
        for smp, blk in results["samples"].items():
            print("==", smp, len(blk), "cells")
            for k, v in blk.items():
                b = v["costs"]["fee0.10_1x"]
                print("  %-44s alerts=%-5d uni=%-4d prec=%-6s net/tr=%-8s tot=%-9s CI=%s MDD=%s SL=%s" % (
                    k, v["alerts"], v["unique_symbols"], v["precision"], b.get("net_mean_pct"),
                    b.get("net_total_pct"), b.get("ci95"), b.get("mdd_pct"), b.get("stop_rate")))
    return results


# ────────────────────────────────────────────── 4) 선택편향
def stage_bias(verbose=True):
    ds = load_panel()
    markets, syms, as_of = ds["markets"], ds["syms"], ds["as_of"]
    rec = receipt_map(lo=int(as_of.min()) - 3600)
    has = np.zeros(len(as_of), dtype=bool)
    for i in range(len(as_of)):
        has[i] = rec.get((markets[int(syms[i])], int(as_of[i]) - 60)) is not None
    idx_al = np.where(has)[0]
    win_lo, win_hi = int(as_of[idx_al].min()), int(as_of[idx_al].max())
    in_win = (as_of >= win_lo) & (as_of <= win_hi)
    f_idx = {f: FEATURES.index(f) for f in ("f_atr14_pct", "f_log_tv_60m", "f_ret_5m", "f_dist_day_high",
                                            "f_z_vol_5m", "f_price_log10")}
    ds_X = ds["X_full"][ds["used"]]

    def desc(mask):
        out = dict(rows=int(mask.sum()), rounds=int(len(np.unique(as_of[mask]))),
                   positives=int(ds["y"][mask].sum()),
                   prevalence=r(float(ds["y"][mask].mean())) if mask.any() else None)
        for f, j in f_idx.items():
            v = ds_X[mask, j]
            v = v[np.isfinite(v)]
            out[f] = r(float(np.mean(v))) if len(v) else None
        for nm, j in (("rule", 0), ("logistic", 1), ("lightgbm", 2)):
            out["score_" + nm] = r(float(np.mean(ds["oof"][mask, j])))
        out["symbols"] = int(len(np.unique(syms[mask])))
        return out
    time_slice = in_win & (~has)
    # 같은 93회차 구간에서 '결정=봉마감(이상)' vs '결정=실수신(현실)' 격리 비교
    proto = load(PROTOCOL_PATH) or {}
    ab = np.load(AB_PATH, allow_pickle=True)
    oof16 = ab["oof16"][ds["used"]]
    rounds_win = sorted({int(t) for t in as_of[in_win]})
    rows_all_win, rows_has_win = collections.defaultdict(list), collections.defaultdict(list)
    for i in range(len(as_of)):
        if in_win[i]:
            rows_all_win[int(as_of[i])].append(i)
            if has[i]:
                rows_has_win[int(as_of[i])].append(i)
    bar_arr = (as_of - 60).astype(np.int64)
    first = np.zeros(len(as_of), dtype=np.int64)
    for i in range(len(as_of)):
        rr = rec.get((markets[int(syms[i])], int(as_of[i]) - 60))
        first[i] = rr if rr is not None else int(as_of[i])
    iso_cmp = {}
    for model, variant in (("rule", "v17"), ("logistic", "v17"), ("logistic", "v16"),
                           ("lightgbm", "v17"), ("lightgbm", "v16")):
        j = 0 if model == "rule" else (1 if model == "logistic" else 2)
        sc = ds["oof"][:, 0] if model == "rule" else (oof16[:, j - 1] if variant == "v16" else ds["oof"][:, j])
        thr = float(proto.get("entry_thresholds", {}).get("fixed", {}).get(model, 0.3))
        row = {}
        for tag, rbr, dec in (("ideal_barclose", rows_all_win, as_of.astype(np.int64)),
                              ("real_receipt", rows_has_win, first)):
            sel = seq_select(rounds_win, rbr, sc, syms, thr, 3)
            trs = _trades_for(ds, dec, bar_arr, sel, 0, {})
            e = economics(trs, ds, 0.10, 0.05)
            row[tag] = dict(alerts=len(sel), net_mean_pct=e.get("net_mean_pct"),
                            net_total_pct=e.get("net_total_pct"), ci95=e.get("ci95"),
                            mdd_pct=e.get("mdd_pct"), stop_rate=e.get("stop_rate"),
                            entry_delay_median_s=e.get("entry_delay_median_s"),
                            precision=r(float(np.mean([ds["y"][i] for i in sel]))) if sel else None)
        iso_cmp["%s|%s" % (model, variant)] = row
    out = dict(generated_at=now_iso(),
               window_isolation=iso_cmp,
               window=[iso(win_lo), iso(win_hi)],
               receipt_verified=desc(has),
               unverified_same_window=desc(time_slice),
               full_panel_in_window=desc(in_win),
               full_panel_all=desc(np.ones(len(as_of), dtype=bool)),
               coverage=dict(verified_share_of_window=r(has.sum() / max(1, in_win.sum())),
                             verified_share_of_all=r(has.sum() / len(as_of)),
                             rounds_verified=int(len(np.unique(as_of[has]))),
                             rounds_in_window=int(len(np.unique(as_of[in_win]))),
                             rows_per_round_verified=r(len(idx_al) / max(1, len(np.unique(as_of[has]))))),
               note=("수신검증 표본은 수집기가 그 시각 그 종목 봉을 실제로 받아둔 행만 남긴다. "
                     "수집 로테이션 때문에 커버리지가 낮고, 남는 종목은 '수집기가 그 분에 돌린 종목'이다 "
                     "→ 표본 자체가 무작위가 아니다."))
    save(BIAS_PATH, out)
    if verbose:
        print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 5) 신규 미래 경보
def live_matrices(lo_ts, hi_ts):
    """라이브 DB(ro)에서 [lo_ts, hi_ts] 구간 1분 격자를 읽어 행렬로(p46 과 동일 규칙)."""
    d = connect_ro()
    markets = [r[0] for r in d.execute(
        "select market from candles_1m where market like 'KRW-%' group by market order by market")]
    lo = int(int(lo_ts) // 60 * 60)
    n_col = int((int(hi_ts) - lo) // 60) + 1
    S = len(markets)
    close = np.full((S, n_col), np.nan, dtype=np.float64)
    high = np.full((S, n_col), np.nan, dtype=np.float64)
    low = np.full((S, n_col), np.nan, dtype=np.float64)
    vol = np.full((S, n_col), np.nan, dtype=np.float64)
    idx = {m: i for i, m in enumerate(markets)}
    cur = d.execute("select market, ts_utc, high, low, close, volume from candles_1m"
                    " where market like 'KRW-%' and ts_utc>=? order by market, ts_utc",
                    (_dt.datetime.fromtimestamp(lo - 120, UTC).strftime("%Y-%m-%dT%H:%M:%S"),))
    n = 0
    for m, ts, h, l, cl, v in cur:
        dd = _dt.datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        if dd.tzinfo is None:
            dd = dd.replace(tzinfo=UTC)
        j = (int(dd.timestamp()) - lo) // 60
        if j < 0 or j >= n_col:
            continue
        i = idx[m]
        high[i, j], low[i, j], close[i, j], vol[i, j] = h, l, cl, v
        n += 1
    d.close()
    return markets, lo, close, high, low, vol


def stage_prospective(verbose=True):
    ds = load_panel()
    lo0 = int(ds["mats"]["lo"])
    # 라이브 DB 최신 봉과 그 시각
    d = connect_ro()
    mx = d.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    dd = _dt.datetime.fromisoformat(str(mx).replace("Z", "+00:00"))
    if dd.tzinfo is None:
        dd = dd.replace(tzinfo=UTC)
    hi_ts = int(dd.timestamp()) + 60
    d.close()
    markets_l, lo, close, high, low, vol = live_matrices(hi_ts - 6 * 3600, hi_ts)
    idx = {m: i for i, m in enumerate(markets_l)}
    last_col_ts = lo + 60 * (close.shape[1] - 1)

    rows = {}
    p = SHADOW_ACTION / "state" / "live_signals.jsonl"
    n_state = 0
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                o = json.loads(line)
            except Exception:
                continue
            n_state += 1
            rows[(o.get("run_id"), o.get("model"), o.get("market"))] = o
    n_db = 0
    c = shadow_ro()
    for row in c.execute("select run_id,model,market,as_of_ts,decision_at,entry_at,entry_px,cls,"
                         "first_received_at,score from signal_ledger where scope='live'"):
        n_db += 1
        k = (row[0], row[1], row[2])
        if k not in rows:
            rows[k] = dict(run_id=row[0], model=row[1], market=row[2], as_of_ts=int(row[3]),
                           decision_at=int(row[4]), entry_at=row[5], entry_px=row[6], cls=row[7],
                           first_received_at=row[8], score=row[9], _from="db")
    c.close()

    detail = []
    for (run_id, model, mkt), o in sorted(rows.items(), key=lambda kv: (kv[1].get("as_of_ts") or 0, kv[0][1])):
        s = idx.get(mkt)
        dec = int(o.get("decision_at") or 0)
        ec = first_close_after(lo, dec) if dec else None
        if s is None or ec is None or ec >= close.shape[1]:
            tr = dict(no_fill=True, gross_pct=None, exit_reason="no_data", hold_min=None, entry_px=None)
        else:
            tr = trade_gross(close, high, low, vol, s, ec)
        entry_ts = int(lo + 60 * (ec + 1)) if ec is not None else None
        mature = bool(entry_ts and entry_ts + 60 * HORIZON <= last_col_ts + 60)
        observed_min = 0 if not entry_ts else max(0, min(HORIZON, int((last_col_ts + 60 - entry_ts) // 60)))
        partial = None
        if entry_ts and entry_ts < last_col_ts and ec is not None:
            k2 = min(ec + HORIZON, close.shape[1] - 1)
            hi = np.nanmax(high[s, ec + 1:k2 + 1]) if k2 > ec else np.nan
            lo_ = np.nanmin(low[s, ec + 1:k2 + 1]) if k2 > ec else np.nan
            e = close[s, ec] if np.isfinite(close[s, ec]) else None
            partial = dict(observed_min=int(observed_min),
                           max_so_far_pct=r((hi / e - 1) * 100) if e and np.isfinite(hi) else None,
                           min_so_far_pct=r((lo_ / e - 1) * 100) if e and np.isfinite(lo_) else None,
                           target_hit_so_far=bool(e and np.isfinite(hi) and hi >= e * 1.05),
                           stop_hit_so_far=bool(e and np.isfinite(lo_) and lo_ <= e * 0.97))
        j0 = (int(o.get("bar_ts") or 0) - lo) // 60 if o.get("bar_ts") else None
        px0 = close[s, j0] if (j0 is not None and 0 <= j0 < close.shape[1] and np.isfinite(close[s, j0])) else None
        drift = ((tr.get("entry_px") / float(px0) - 1.0) * 100.0) if (tr.get("entry_px") and px0) else None
        determ = None
        if mature:
            determ = None            # 성숙 건은 exit_reason 으로 따로 집계
        elif partial and partial["stop_hit_so_far"]:
            determ = "stop_determined_early"
        elif partial and partial["target_hit_so_far"]:
            determ = "target_determined_early"
        detail.append(dict(run_id=run_id, model=model, market=mkt, decision_at=iso(dec) if dec else None,
                           entry_at=iso(entry_ts) if entry_ts else None, entry_ts=entry_ts, mature=mature,
                           observed_min=observed_min, exit_reason=tr["exit_reason"],
                           gross_pct=tr["gross_pct"], hold_min=tr["hold_min"], dec_ts=dec,
                           pre_entry_drift_pct=r(drift), determined=determ, partial=partial))
    matured = [d for d in detail if d["mature"]]
    determined = [d for d in detail if d["determined"]]
    out = dict(generated_at=now_iso(), last_bar_at=iso(last_col_ts),
               matured_exit_mix=dict(collections.Counter(x["exit_reason"] for x in matured)),
               matured_unpriced=sum(1 for x in matured
                                    if x["exit_reason"] in ("no_fill", "no_exit_bar", "no_data")),
               n_state_rows=n_state, n_db_rows=n_db, n_union=len(rows),
               n_runs=len({d["run_id"] for d in detail}),
               runs=sorted({d["run_id"] for d in detail}),
               window=[min(d["decision_at"] for d in detail if d["decision_at"]),
                       max(d["decision_at"] for d in detail if d["decision_at"])] if detail else None,
               n_matured=len(matured),
               earliest_maturity=iso(min(d["entry_ts"] for d in detail if d["entry_ts"])
                                     + 60 * HORIZON) if any(d["entry_ts"] for d in detail) else None,
               latest_maturity=iso(max(d["entry_ts"] for d in detail if d["entry_ts"])
                                   + 60 * HORIZON) if any(d["entry_ts"] for d in detail) else None,
               n_determined_early=len(determined),
               determined_mix=dict(collections.Counter(d["determined"] for d in determined)),
               matured_econ=None,
               detail=detail)
    if matured:
        trs = [dict(gross_pct=d["gross_pct"], exit_reason=d["exit_reason"], no_fill=d["gross_pct"] is None,
                    decision_at=d["dec_ts"], entry_at=d["entry_ts"], symbol=d["market"],
                    exit_at=(d["entry_ts"] + 60 * (d["hold_min"] or HORIZON)),
                    pre_entry_drift_pct=d.get("pre_entry_drift_pct"),
                    hold_min=d["hold_min"], trading_day=0) for d in matured]
        out["matured_econ"] = {k: v for k, v in economics(trs, None, 0.10, 0.05).items()
                               if k not in ("exit_mix", "cost")}
        out["matured_econ"]["by_model"] = {}
        for m in ("rule", "logistic", "lightgbm"):
            sub = [dict(gross_pct=d["gross_pct"], exit_reason=d["exit_reason"],
                        no_fill=d["gross_pct"] is None, decision_at=d["dec_ts"],
                        entry_at=d["entry_ts"], exit_at=d["entry_ts"] + 60 * (d["hold_min"] or HORIZON),
                        pre_entry_drift_pct=d.get("pre_entry_drift_pct"),
                        hold_min=d["hold_min"], symbol=d["market"], trading_day=0)
                   for d in matured if d["model"] == m]
            if sub:
                out["matured_econ"]["by_model"][m] = {
                    k: v for k, v in economics(sub, None, 0.10, 0.05).items() if k not in ("exit_mix", "cost")}
    save(PROSP_PATH, out)
    if verbose:
        print(json.dumps({k: v for k, v in out.items() if k != "detail"}, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 6) 경계
LIVE_FILES = [
    "scheduled-actions/📈-업비트-모의투자-분석/check.sh",
    "scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py",
    "scheduled-actions/📊-업비트-전진검증-채점/check.sh",
    "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh",
    "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh",
    "scheduled-actions/🔬-자가발전-패턴-연구/check.sh",
    "research/forward_tracker.py",
    "research/forward_tracker_kr_s16.py",
    "research/forward_tracker_kr_vcp.py",
    "research/p45_common_ckpt_and_d70c_ab.py",
    "research/p46_up_shadow_causality_and_models.py",
    "research/p45_up_shadow_pipeline.py",
    "research/knowledge_ledger.py",
]


def stage_boundary(verbose=True):
    prev = load(BOUNDARY_PATH, {}) or {}
    cur = {}
    for rel in LIVE_FILES:
        p = WS / rel
        if not p.exists():
            cur[rel] = dict(missing=True)
            continue
        st = p.stat()
        cur[rel] = dict(sha1=sha1_file(p), size=st.st_size,
                        mtime=_dt.datetime.fromtimestamp(st.st_mtime, KST).strftime("%Y-%m-%d %H:%M:%S"))
    dbs = {}
    for p in sorted(SA.rglob("state/*.db")) + sorted((RES / "forward_tracks").rglob("*.db")):
        if p.exists():
            st = p.stat()
            dbs[str(p.relative_to(WS))] = dict(size=st.st_size)
    out = dict(at=now_iso(), files=cur, dbs=dbs)
    if prev.get("files"):
        diff = {k: (prev["files"].get(k), cur.get(k)) for k in cur
                if k in prev["files"] and prev["files"][k].get("sha1") != cur[k].get("sha1")}
        out["diff_vs_first_snapshot"] = dict(n=len(diff), files=diff)
    else:
        out["diff_vs_first_snapshot"] = None
    # p46 baseline 과도 대조
    p46b = load(P46 / "live_code_baseline.json", {}) or {}
    same, comp, diff46 = 0, 0, {}
    for rel, v in p46b.items():
        if rel not in cur:
            continue
        comp += 1
        if cur[rel].get("sha1") == v.get("sha1"):
            same += 1
        else:
            diff46[rel] = dict(p46=v.get("sha1"), now=cur[rel].get("sha1"))
    out["vs_p46_baseline"] = dict(compared=comp, same=same, diff=diff46,
                                  not_in_p47_snapshot=[k for k in p46b if k not in cur])
    if not prev.get("files"):
        save(BOUNDARY_PATH, out)
    else:
        keep_first = dict(prev)
        keep_first["diff_vs_first_snapshot"] = out["diff_vs_first_snapshot"]
        keep_first["at_end"] = out["at"]
        keep_first["vs_p46_baseline"] = out["vs_p46_baseline"]
        save(BOUNDARY_PATH, keep_first)
        out = keep_first
    if verbose:
        print(json.dumps({"n_files": len(cur), "diff": out["diff_vs_first_snapshot"],
                          "vs_p46": out["vs_p46_baseline"]}, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 7) 보고서
def fmt(x, n=2, dash="—"):
    if x is None:
        return dash
    try:
        return ("%%.%df" % n) % float(x)
    except Exception:
        return str(x)


def _row(c, fee="fee0.10_1x", vname=None):
    b = c["costs"][fee]
    ci = b.get("ci95")
    cis = f"{fmt(ci[0],2)}~{fmt(ci[1],2)}" if ci else "—"
    return (f"| {c['model']} | {vname or c['variant']} | {c['alerts']} | {c['unique_symbols']} | "
            f"{fmt(c['precision'],3)} | {fmt(b.get('net_mean_pct'),3)} | {fmt(b.get('net_total_pct'),1)} | "
            f"{cis} | {fmt(b.get('mdd_pct'),1)} | {fmt(b.get('stop_rate'),3)} | "
            f"{fmt(b.get('target_rate'),3)} | {fmt(b.get('timeout_rate'),3)} |")


def stage_report(verbose=True):
    proto = load(PROTOCOL_PATH) or {}
    audit = load(AUDIT_PATH) or {}
    abj = load(P47 / "ab.json") or {}
    seq = load(SEQ_PATH) or {}
    bias = load(BIAS_PATH) or {}
    pros = load(PROSP_PATH) or {}
    bnd = load(BOUNDARY_PATH) or {}
    ledger = load(RES / "test_results" / "verify_p47_ledger_fix_20261121.json") or {}
    S1 = seq.get("samples", {}).get("S1", {})
    S2 = seq.get("samples", {}).get("S2", {})

    def C(tag, model, variant, reg, K, lag=0):
        return seq["samples"][tag].get(f"{tag}|{model}|{variant}|{reg}|K{K}|lag{lag}")

    lgb17 = C("S1", "lightgbm", "v17", "fixed", 3)
    lgb16 = C("S1", "lightgbm", "v16", "fixed", 3)
    log17 = C("S1", "logistic", "v17", "fixed", 3)
    rul = C("S1", "rule", "v17", "fixed", 3)
    lgb16d = C("S1", "lightgbm", "v16", "daily", 3)
    b16 = lgb16["costs"]["fee0.10_1x"]
    b16x2 = lgb16["costs"]["fee0.30_2x"]
    s2l = C("S2", "lightgbm", "v16", "fixed", 3)
    s2c = C("S2", "lightgbm", "causal", "fixed", 3)
    s2f = C("S2", "lightgbm", "v17", "fixed", 3)
    iso = bias.get("window_isolation", {})
    aps = seq.get("ap", {}).get("values", {})
    em = audit.get("empirical", {})
    k3s = em.get("lightgbm", {}).get("K_3", {})

    H = []
    A = H.append
    A("# GPT 47차 보고서 — 실전형 LightGBM 경제성 · 순차 고정 평가")
    A("")
    A(f"생성: {now_iso()} · 프로토콜 `{proto.get('version','?')}` "
      f"(sha256 `{str(proto.get('sha256'))[:12]}…`, 고정 {proto.get('frozen_at','?')})")
    A("")
    A("실행: `research/p47_lgbm_economic_eval.py` · 독립검증: `research/verify_p47.py`")
    A("")
    A("대상: 2026-11-21 제47차 지시 2·3·4항. 라이브 수집기·예산·forward_tracks·D70c·모의투자·실거래 **무수정**")
    A("")
    A("---")
    A("")
    A("## 0. 결론 요약")
    A("")
    A(f"**1. K=3/10/30 은 '전체기간 사후 Top-K' 였다 — 실시간 전진 성적이 아니다.** "
      f"p46 `stage_models` 는 `np.argsort(-score[idx_al])` 로 수신정렬 표본 전체를 점수 정렬한 뒤 "
      f"`selected()` 가 누적 K건에서 멈춘다. LightGBM K=3 은 93회차 전체에서 **알림 3건**, "
      f"그 3건이 {k3s.get('distinct_rounds','?')}개 회차에 흩어져 있고, "
      f"**3건 모두** 같은 종목의 더 이른 알림을 더 늦은(점수가 높은) 알림이 밀어낸 결과다"
      f"(`alerts_not_symbol_first_alert=3/3`). 실시간에는 미래 알림을 알 수 없으므로 재현 불가다. "
      f"46차 K=3 표(정밀도 0.667·순손익 -0.43~+2.23%/건)와 p45 K=61 +0.74%/건은 실시간 기대수익에서 **철회**한다.")
    A("")
    A(f"**2. 회차별 순차 판단만으로 다시 재면, LightGBM 단독의 우위는 통계적으로 확인되지 않는다.** "
      f"교차단면 특징을 뺀 LightGBM(16특징)이 S1({seq.get('eval_rounds')}회차, 문턱 0.30, 회차당 3건, "
      f"쿨다운 60분, 진입=결정 이후 첫 봉 종가)에서 "
      f"순손익 **{fmt(b16.get('net_mean_pct'),3)}%/건 · 합계 {fmt(b16.get('net_total_pct'),1)}% · "
      f"95% CI {fmt((b16.get('ci95') or [None])[0],2)}~{fmt((b16.get('ci95') or [None,None])[1],2)} · "
      f"MDD {fmt(b16.get('mdd_pct'),1)}%p · 손절률 {fmt(b16.get('stop_rate'),3)}** 로 양수지만 "
      f"**CI 하한이 0 이하**다. 0.30%/2x 슬리피지에서는 "
      f"{fmt(b16x2.get('net_mean_pct'),3)}%/건이다. 프로토콜의 승격 기준(CI 하한>0)을 통과한 셀은 **0개**다.")
    A("")
    A(f"**3. f_market_med60 은 그냥 빼도 된다.** 제외 재학습(16특징)이 동결 17특징보다 나쁘지 않다 — "
      f"AP {fmt(aps.get('lightgbm|v16'),3)} vs {fmt(aps.get('lightgbm|v17'),3)}, "
      f"순손익/건 {fmt(lgb16['costs']['fee0.10_1x'].get('net_mean_pct'),3)}% vs "
      f"{fmt(lgb17['costs']['fee0.10_1x'].get('net_mean_pct'),3)}%. "
      f"그리고 이 특징은 결정시점에 계산되지 않는다: 실제 수신이 확인된 종목은 중앙 "
      f"**{fmt(abj.get('causal_rows',{}).get('cover_median'),0)}개**(같은 분 값이 있는 종목 중앙 "
      f"{fmt(abj.get('causal_rows',{}).get('finite_median'),0)}개)뿐이다. "
      f"인과 재계산(A)도 성적을 떨어뜨리지 않았다(S2 {fmt(s2c['costs']['fee0.10_1x'].get('net_mean_pct'),3)}% vs "
      f"동결 {fmt(s2f['costs']['fee0.10_1x'].get('net_mean_pct'),3)}%).")
    A("")
    A(f"**4. 경보→체결 간극이 수익 전체를 삼킬 수 있다.** 같은 93회차·같은 종목·같은 순서에서 "
      f"결정을 봉마감으로 두면 LightGBM(v16) {fmt((iso.get('lightgbm|v16') or {}).get('ideal_barclose',{}).get('net_mean_pct'),3)}%/건, "
      f"실수신 시각으로 두면 {fmt((iso.get('lightgbm|v16') or {}).get('real_receipt',{}).get('net_mean_pct'),3)}%/건. "
      f"실제 결정 지연은 1~9분(중앙 3~4분)이고, 그 사이 진입가가 중앙 +0.44% 밀린다.")
    A("")
    me = pros.get("matured_econ") or {}
    A(f"**5. 신규 미래 경보는 아직 판정 불가.** 수신정렬 러너가 "
      f"{pros.get('window',['—','—'])[0][:16]}~{pros.get('window',['—','—'])[1][:16]} 에 "
      f"**{pros.get('n_union')}건/{pros.get('n_runs')}회차**를 냈고, 60분 라벨이 성숙한 경보는 "
      f"**{pros.get('n_matured')}건**(가격 확인 {me.get('traded')}건 · 비용차감 순손익 평균 "
      f"{fmt(me.get('net_mean_pct'),2)}%/건·승률 {fmt(me.get('win_rate'),2)}), 조기 확정(손절/목표) "
      f"{pros.get('n_determined_early')}건이다. 성숙 {pros.get('n_matured')}건 중 "
      f"{pros.get('matured_unpriced')}건은 진입·청산 분봉 결측으로 가격 확인이 안 된다. "
      f"어느 쪽이든 판정을 말할 크기가 아니다.")
    A("")
    A("---")
    A("")
    A("## 1. 코드 감사 — K=3/10/30 은 전체기간 사후 Top-K")
    A("")
    A(f"### 1.1 근거 코드 (`{audit.get('file')}`, sha1 `{str(audit.get('script_sha1'))[:12]}`)")
    A("")
    A("```")
    for l in audit.get("key_lines", []):
        A(f"{l['line']:5d}  {l['text']}")
    A("```")
    A("")
    A("`selected()` 는 점수 정렬 인덱스를 훑으며 `if len(out) >= K: break` 로 **누적 K건**에서 멈추고, "
      "`order_all` 은 수신정렬 표본 **전체**를 대상으로 한다. 즉 K=3 은 '회차당 3건'이 아니라 "
      "'8시간 전체에서 3건'이다.")
    A("")
    A("### 1.2 실측 — K별 알림의 회차 분포")
    A("")
    A("| 모델 | K | 알림 | 알림 있는 회차 | 회차 비중 | 한 회차 최대 | 정밀도 | 같은 종목의 더 이른 알림을 미래 알림이 밀어낸 건수 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for m in ("rule", "logistic", "lightgbm"):
        for K in (3, 10, 30):
            b = em.get(m, {}).get(f"K_{K}", {})
            A(f"| {m} | {K} | {b.get('alerts')} | {b.get('distinct_rounds')} | {fmt(b.get('rounds_share'),3)} | "
              f"{b.get('max_alerts_in_one_round')} | {fmt(b.get('precision'),3)} | {b.get('alerts_not_symbol_first_alert')} |")
    A("")
    A(f"수신정렬 표본은 {audit.get('aligned_sample',{}).get('rows')}행 / "
      f"{audit.get('aligned_sample',{}).get('rounds')}회차 / 양성 {audit.get('aligned_sample',{}).get('positives')}건이다. "
      f"K=3 은 그중 {em.get('lightgbm',{}).get('K_3',{}).get('distinct_rounds')}개 회차에서만 알림을 낸다. "
      f"회차당 상한이 걸려야 하는 순차 판단과 구조가 다르다.")
    A("")
    A("**추가로 확인된 누출**: 점수 순서로 쿨다운을 적용하면 같은 종목의 **더 이른** 알림이 **더 늦은** "
      "알림의 높은 점수 때문에 탈락한다. K=3 lightgbm 은 3건 전부, K=30 은 "
      f"{em.get('lightgbm',{}).get('K_30',{}).get('alerts_not_symbol_first_alert')}/30건이 그런 경우다. "
      "실시간 재현이 불가능한 선택이다.")
    A("")
    A("### 1.3 조치")
    A("")
    A("- K=3/10/30 및 p45 K=61 수치는 **실시간 전진 성적에서 제외**한다. 아래 3·4장의 회차별 순차 결과만 성적으로 쓴다.")
    A("- p46 정렬 러너(`stage_live`)는 회차별 순차(top_k=3/모델)로 구현돼 있다 — 즉 46차의 백테스트와 러너가 "
      "서로 다른 규칙을 쓰고 있었다. 이 보고서는 러너와 같은 규칙(회차 순차)으로 다시 쟀다.")
    A("")
    A("### 1.4 순위품질(AP)의 출처")
    A("")
    A(f"평가 구간 {seq.get('ap',{}).get('rows')}행 / 양성 {seq.get('ap',{}).get('positives')} "
      f"(유병률 {fmt(seq.get('ap',{}).get('prevalence'),3)}) 에서:")
    A("")
    A("| 모델 · 특징 | AP |")
    A("| --- | --- |")
    for k in ("rule|v17", "logistic|v17", "logistic|v16", "lightgbm|v17", "lightgbm|v16"):
        A(f"| {k.replace('|',' · ')} | {fmt(aps.get(k),4)} |")
    A("")
    A("→ 교차단면 특징을 빼도 AP 차이는 0.01 수준이다. 46차가 본 LightGBM 우위는 이 특징에서 오지 않았다.")
    A("")
    A("---")
    A("")
    A("## 2. 사전 고정 프로토콜 (평가 전에 파일로 고정)")
    A("")
    A("| 항목 | 값 |")
    A("| --- | --- |")
    A(f"| 워밍업(문턱 고정 전용) | {proto.get('warmup',{}).get('rounds')}회차 · "
      f"{proto.get('warmup',{}).get('window',['',''])[0][:16]} ~ {proto.get('warmup',{}).get('window',['',''])[1][:16]} |")
    A(f"| 평가 구간 | {proto.get('warmup',{}).get('eval_rounds')}회차 · "
      f"{proto.get('warmup',{}).get('eval_window',['',''])[0][:16]} ~ {proto.get('warmup',{}).get('eval_window',['',''])[1][:16]} "
      f"(워밍업 직후 60분 purge) |")
    A("| 고정 문턱 | 규칙 1.0 (= zvol≥2.5 & ret5≥1.0%) · 로지스틱 0.30 · LightGBM 0.30 |")
    A(f"| 경보 예산 | 회차당 3건(기본) · 1·5건(민감도) · 종목당 60분 쿨다운 · "
      f"동일예산 비교는 일일 {proto.get('alert_budget',{}).get('eq_budget_daily')}건 상한 |")
    A("| 진입 | 결정 시각 **이후** 마감되는 첫 봉 종가 (entry_at > decision_at) |")
    A("| 청산 | +5.0% / −3.0% / 60분, 동시 도달은 손절(보수적) |")
    A("| 비용 | 수수료 0.10 / 0.20 / 0.30% · 슬리피지 1x=0.05%/side, 2x=0.10%/side |")
    A("| 순손익 | gross − 수수료 − 2×슬리피지 |")
    A("| MDD | 청산시각 순 누적 순손익의 최대 낙폭(%p) |")
    A("| 95% CI | 건별 순손익 평균 부트스트랩 95%(재표본 4,000 · seed 47) |")
    A("| 승격 기준 | (i) 비용차감 순손익 반복 양수 (ii) 95% CI 하한 > 0 (iii) MDD 허용 |")
    A("")
    A(f"프로토콜 파일 `research/.p47_shadow/protocol_p47.json` 의 sha256 은 `{proto.get('sha256')}` 이고, "
      f"평가 결과 JSON 이 같은 해시를 인용한다. 파일 생성({proto.get('frozen_at')})이 평가 산출물보다 앞선다(검증 2항).")
    A("")
    A("---")
    A("")
    A("## 3. 순차 Shadow 평가 — S1 (패널 OOF, 수신 미확인 행 포함)")
    A("")
    A(f"결정=봉마감, 진입=결정 이후 첫 봉 종가. **수집 지연이 0**이라는 이상 조건이므로 '전략 자체의 경제성'을 본다. "
      f"{seq.get('eval_rounds')}회차 / {seq.get('ap',{}).get('rows')}행. 비용 0.10%·슬리피지 1x 표.")
    A("")
    A("### 3.1 고정 문턱 · 회차당 3건")
    A("")
    A("| 모델 | 특징 | 알림 | 고유종목 | 정밀도 | 순손익/건% | 합계% | 95% CI | MDD%p | 손절률 | 목표률 | 만기률 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for c in (rul, log17, lgb17, C("S1", "logistic", "v16", "fixed", 3), lgb16):
        A(_row(c))
    A("")
    A("### 3.2 동일 경보 예산(모델 공통 일일 "
      f"{proto.get('alert_budget',{}).get('eq_budget_daily')}건) — 알림 부담을 같게 두고 비교")
    A("")
    A("| 모델 | 특징 | 알림 | 고유종목 | 정밀도 | 순손익/건% | 합계% | 95% CI | MDD%p | 손절률 | 목표률 | 만기률 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for c in (C("S1", "rule", "v17", "daily", 3), C("S1", "logistic", "v17", "daily", 3),
              C("S1", "logistic", "v16", "daily", 3), C("S1", "lightgbm", "v17", "daily", 3),
              C("S1", "lightgbm", "v16", "daily", 3)):
        A(_row(c))
    A("")
    A("### 3.3 비용 · 슬리피지 6 시나리오 (고정 문턱 · K=3 · LightGBM 16특징)")
    A("")
    A("| 수수료 | 슬리피지 | 순손익/건% | 합계% | MDD%p | 95% CI |")
    A("| --- | --- | --- | --- | --- | --- |")
    for fee in ("0.10", "0.20", "0.30"):
        for sn in ("1x", "2x"):
            b = lgb16["costs"][f"fee{fee}_{sn}"]
            ci = b.get("ci95")
            A(f"| {fee}% | {sn} | {fmt(b.get('net_mean_pct'),3)} | {fmt(b.get('net_total_pct'),1)} | "
              f"{fmt(b.get('mdd_pct'),1)} | "
              f"{(fmt(ci[0],2)+'~'+fmt(ci[1],2)) if ci else '—'} |")
    A("")
    n1, n2 = len(S1), len(S2)
    A(f"같은 6 시나리오를 모든 모델·특징·문턱·예산 조합에 대해서도 계산했고 백데이터 "
      f"`gpt_47th_20261121.json` 의 `sequential.samples.*.costs` 에 전부 들어 있다"
      f"(S1 {n1}셀 + S2 {n2}셀 = {n1+n2}셀 × 6 = {(n1+n2)*6}시나리오).")
    A("")
    A("### 3.4 경보 예산 민감도 (고정 문턱 · 0.10%/1x)")
    A("")
    A("| 모델 | K | 알림/회차 | 알림 | 순손익/건% | 합계% | 95% CI |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for m, v in (("rule", "v17"), ("logistic", "v17"), ("lightgbm", "v17"), ("lightgbm", "v16")):
        for K in (1, 3, 5):
            c = C("S1", m, v, "fixed", K)
            b = c["costs"]["fee0.10_1x"]
            ci = b.get("ci95")
            A(f"| {m}({v}) | {K} | {fmt(c.get('alert_rate_per_round'),3)} | {c['alerts']} | "
              f"{fmt(b.get('net_mean_pct'),3)} | {fmt(b.get('net_total_pct'),1)} | "
              f"{(fmt(ci[0],2)+'~'+fmt(ci[1],2)) if ci else '—'} |")
    A("")
    A("### 3.5 문턱 제거(ablation) — 문턱이 실제로 일하는가")
    A("")
    A("| 모델 | 문턱 | 알림 | 정밀도 | 순손익/건% | 합계% | 95% CI |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for m, v in (("rule", "v17"), ("logistic", "v17"), ("lightgbm", "v17"), ("lightgbm", "v16")):
        for reg in ("fixed", "off"):
            c = C("S1", m, v, reg, 3)
            b = c["costs"]["fee0.10_1x"]
            ci = b.get("ci95")
            A(f"| {m}({v}) | {reg} | {c['alerts']} | {fmt(c.get('precision'),3)} | "
              f"{fmt(b.get('net_mean_pct'),3)} | {fmt(b.get('net_total_pct'),1)} | "
              f"{(fmt(ci[0],2)+'~'+fmt(ci[1],2)) if ci else '—'} |")
    A("")
    A("### 3.6 결정 지연 300초 악화 (고정 문턱 · K=3)")
    A("")
    A("| 모델 | 지연 | 알림 | 진입 지연 중앙(초) | 순손익/건% | 합계% | MDD%p | 95% CI |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for m, v in (("rule", "v17"), ("logistic", "v17"), ("lightgbm", "v17"), ("lightgbm", "v16")):
        for lag, txt in ((0, "0초"), (300, "300초")):
            c = C("S1", m, v, "fixed", 3, lag)
            b = c["costs"]["fee0.10_1x"]
            ci = b.get("ci95")
            A(f"| {m}({v}) | {txt} | {c['alerts']} | {fmt(b.get('entry_delay_median_s'),0)} | "
              f"{fmt(b.get('net_mean_pct'),3)} | {fmt(b.get('net_total_pct'),1)} | {fmt(b.get('mdd_pct'),1)} | "
              f"{(fmt(ci[0],2)+'~'+fmt(ci[1],2)) if ci else '—'} |")
    A("")
    A("→ S1 전체에서는 5분 지연의 평균 비용이 작다(진입 전 상승 평균 +0.09%, 중앙은 0에 가깝다). "
      "그러나 4·5장처럼 특정 구간에서는 1분 지연이 1%p를 넘게 깎는다(분포가 두껍다).")
    A("")
    A("---")
    A("")
    A("## 4. 순차 Shadow 평가 — S2 (수신검증, 결정=실수신 시각)")
    A("")
    A(f"{bias.get('receipt_verified',{}).get('rows')}행 / {bias.get('receipt_verified',{}).get('rounds')}회차 · "
      f"{bias.get('window',['',''])[0][:16]} ~ {bias.get('window',['',''])[1][:16]} · "
      f"양성 {bias.get('receipt_verified',{}).get('positives')}(유병률 {fmt(bias.get('receipt_verified',{}).get('prevalence'),3)}). "
      f"결정 시각은 수집기가 실제로 봉을 받은 시각이고, 진입은 그 시각 이후 마감되는 첫 봉이다.")
    A("")
    A("### 4.1 특징 A/B/C (고정 문턱 · K=3 · 0.10%/1x)")
    A("")
    A("| 모델 | 특징 | 알림 | 고유종목 | 정밀도 | 순손익/건% | 합계% | 95% CI | MDD%p | 손절률 | 목표률 | 만기률 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    A(_row(C("S2", "rule", "v17", "fixed", 3), vname="v17"))
    A(_row(s2f, vname="C 동결(기존 값)"))
    A(_row(s2c, vname="A 수신가능 재계산"))
    A(_row(s2l, vname="B 제외 재학습"))
    A("")
    A(f"- 교차단면 특징의 인과적 가용성: 결정시점에 실제로 쓸 수 있었던 종목 수 중앙 "
      f"**{fmt(abj.get('causal_rows',{}).get('cover_median'),0)}개**(평균 {fmt(abj.get('causal_rows',{}).get('cover_mean'),1)}, "
      f"최대 {abj.get('causal_rows',{}).get('cover_max')}) vs 동결 특징이 쓴 값이 있는 종목 중앙 "
      f"{fmt(abj.get('causal_rows',{}).get('finite_median'),0)}개. 기존 값은 결정시점에 알 수 없는 종목까지 섞였다.")
    A(f"- A(인과 재계산)는 C(비인과) 대비 {fmt(s2c['costs']['fee0.10_1x'].get('net_mean_pct'),3)}% vs "
      f"{fmt(s2f['costs']['fee0.10_1x'].get('net_mean_pct'),3)}%/건 — 인과적으로 다시 계산해도 성적이 무너지지 않는다. "
      f"B(제외)도 {fmt(s2l['costs']['fee0.10_1x'].get('net_mean_pct'),3)}%/건이다.")
    A("")
    A("### 4.2 S2 비용 시나리오 (LightGBM 16특징)")
    A("")
    A("| 수수료 | 슬리피지 | 순손익/건% | 합계% | 95% CI |")
    A("| --- | --- | --- | --- | --- |")
    for fee in ("0.10", "0.20", "0.30"):
        for sn in ("1x", "2x"):
            b = s2l["costs"][f"fee{fee}_{sn}"]
            ci = b.get("ci95")
            A(f"| {fee}% | {sn} | {fmt(b.get('net_mean_pct'),3)} | {fmt(b.get('net_total_pct'),1)} | "
              f"{(fmt(ci[0],2)+'~'+fmt(ci[1],2)) if ci else '—'} |")
    A("")
    A("### 4.3 진입 전 상승(라벨과 체결의 간극)")
    A("")
    A("| 표본 | 모델 | 진입 지연 중앙(초) | 결정봉 종가 대비 진입가 중앙% | 순손익/건% |")
    A("| --- | --- | --- | --- | --- |")
    for tag in ("S1", "S2"):
        for m, v in (("lightgbm", "v16"), ("logistic", "v17")):
            c = C(tag, m, v, "fixed", 3)
            b = c["costs"]["fee0.10_1x"]
            A(f"| {tag} | {m}({v}) | {fmt(b.get('entry_delay_median_s'),0)} | "
              f"{fmt(b.get('pre_entry_drift_median_pct'),3)} | {fmt(b.get('net_mean_pct'),3)} |")
    A("")
    A("→ S2의 진입 지연 중앙은 35~47초지만, **결정 지연(봉마감→수신)** 은 113~546초였다. "
      "그 사이 시세가 이미 올라 있어 +5% 목표까지의 거리가 줄고 손절은 가까워진다.")
    A("")
    A("---")
    A("")
    A("## 5. 수신 미확인 행 분리와 선택편향")
    A("")
    A("| 집단 | 행 | 회차 | 양성 | 유병률 | ATR14% | log거래대금 | ret5 | 고유종목 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm, k in (("수신검증(S2)", "receipt_verified"), ("같은 구간·수신 미확인", "unverified_same_window"),
                  ("같은 구간·전체", "full_panel_in_window"), ("전체 패널", "full_panel_all")):
        x = bias.get(k, {})
        A(f"| {nm} | {x.get('rows')} | {x.get('rounds')} | {x.get('positives')} | {fmt(x.get('prevalence'),3)} | "
          f"{fmt(x.get('f_atr14_pct'),2)} | {fmt(x.get('f_log_tv_60m'),2)} | {fmt(x.get('f_ret_5m'),4)} | {x.get('symbols')} |")
    A("")
    A(f"- 수신검증 표본은 **같은 93회차 구간 행의 {fmt((bias.get('coverage',{}).get('verified_share_of_window') or 0)*100,1)}%** "
      f"를 덮는다(구간 안에서는 수집이 거의 전부 확인됨). 즉 S2 의 편향은 '구간 안 무작위성'이 아니라 "
      f"**구간 자체가 24종목짜리 얇은 판넬**이라는 점이다(전체 패널 86종목).")
    A(f"- 전체 패널 대비 수신검증 비중은 {fmt((bias.get('coverage',{}).get('verified_share_of_all') or 0)*100,1)}% "
      f"(93/2,103회차). 그래서 S2 는 '방향'만 읽고, 크기는 S1 으로 본다.")
    A("")
    A("### 5.1 같은 구간에서 '결정=봉마감(이상)' vs '결정=실수신(현실)' 격리")
    A("")
    A("| 모델 | 이상 알림 | 이상 순손익/건% | 현실 알림 | 현실 순손익/건% | 차이(%p) |")
    A("| --- | --- | --- | --- | --- | --- |")
    for k, v in iso.items():
        a, bb = v.get("ideal_barclose", {}), v.get("real_receipt", {})
        d_ = (a.get("net_mean_pct") or 0) - (bb.get("net_mean_pct") or 0)
        A(f"| {k.replace('|',' · ')} | {a.get('alerts')} | {fmt(a.get('net_mean_pct'),3)} | "
          f"{bb.get('alerts')} | {fmt(bb.get('net_mean_pct'),3)} | {fmt(d_,3)} |")
    A("")
    A("→ 종목·순서·문턱이 모두 같고 **결정 시각만** 다른 비교다. 여기서 부호가 뒤집힌다. "
      "즉 47차의 남은 과제는 모델 개선이 아니라 **수신 지연 자체**다.")
    A("")
    A("---")
    A("")
    A("## 6. 신규 미래 경보(수신정렬 러너) — 최신 분까지")
    A("")
    A(f"- 원장: state `live_signals.jsonl` {pros.get('n_state_rows')}행 + `p46_shadow.db` live "
      f"{pros.get('n_db_rows')}행 → 중복 제거 **{pros.get('n_union')}행 / {pros.get('n_runs')}회차**")
    A(f"- 구간: {pros.get('window',['—','—'])[0][:16]} ~ {pros.get('window',['—','—'])[1][:16]} · "
      f"마지막 1분봉 **{str(pros.get('last_bar_at'))[:16]}**")
    A(f"- **성숙(진입+60분 경과) {pros.get('n_matured')}건** · 가장 이른 성숙 "
      f"{str(pros.get('earliest_maturity'))[:16]} · 가장 늦은 성숙 {str(pros.get('latest_maturity'))[:16]}")
    A(f"- 60분을 채우기 전에 확정된 건(손절/목표 조기 도달) {pros.get('n_determined_early')}건 "
      f"{json.dumps(pros.get('determined_mix',{}), ensure_ascii=False)}")
    me2 = pros.get("matured_econ") or {}
    if me2:
        A("")
        A(f"- 성숙 {pros.get('n_matured')}건의 청산 구성: "
          f"{json.dumps(pros.get('matured_exit_mix',{}), ensure_ascii=False)} · "
          f"**가격 확인 불가 {pros.get('matured_unpriced')}건**")
        A(f"  (진입/청산 분봉이 수집 데이터에 없어 체결가를 확인할 수 없다 — 수집 로테이션 공백이지 "
          f"'거래 불가'의 증거는 아니다. S1·S2 는 밀집 종목만 남긴 판넬이라 무체결률이 1% 미만이다.)")
        A("")
        A(f"**성숙 경보 실측(비용 0.10%·슬리피지 1x, 가격 확인된 건만)**: 알림 {me2.get('alerts')}건 / 체결 {me2.get('traded')}건 · "
          f"순손익 **{fmt(me2.get('net_mean_pct'),3)}%/건**(합계 {fmt(me2.get('net_total_pct'),1)}%) · "
          f"승률 {fmt(me2.get('win_rate'),2)} · MDD {fmt(me2.get('mdd_pct'),1)}%p · "
          f"손절 {fmt(me2.get('stop_rate'),3)}·목표 {fmt(me2.get('target_rate'),3)}·만기 {fmt(me2.get('timeout_rate'),3)}")
        bm = me2.get("by_model") or {}
        if bm:
            A("")
            A("| 모델 | 알림 | 체결 | 순손익/건% | 합계% | 승률 |")
            A("| --- | --- | --- | --- | --- | --- |")
            for m, x in bm.items():
                A(f"| {m} | {x.get('alerts')} | {x.get('traded')} | {fmt(x.get('net_mean_pct'),3)} | "
                  f"{fmt(x.get('net_total_pct'),1)} | {fmt(x.get('win_rate'),2)} |")
    A("")
    A("| 모델 | 경보 | 손절 조기확정 | 목표 조기확정 | 성숙 |")
    A("| --- | --- | --- | --- | --- |")
    det = pros.get("detail", [])
    for m in ("rule", "logistic", "lightgbm"):
        n_m = sum(1 for x in det if x["model"] == m)
        A(f"| {m} | {n_m} | {sum(1 for x in det if x['model']==m and x.get('determined')=='stop_determined_early')} | "
          f"{sum(1 for x in det if x['model']==m and x.get('determined')=='target_determined_early')} | "
          f"{sum(1 for x in det if x['model']==m and x.get('mature'))} |")
    A("")
    A(f"→ 러너는 {pros.get('window',['',''])[1][:16]} 까지 {pros.get('n_runs')}회차를 돌며 회차당 9건(3모델×3)을 계속 냈다. "
      f"60분 라벨이 성숙한 경보가 **{pros.get('n_matured')}건**이라 경제성 판정은 아직 불가하다. "
      f"성숙 1건당 1시간이 걸리므로 5분 회차·회차당 9건이면 하루 약 2,500건이 쌓인다 — 성숙 경보 300건이면 3시간 남짓이다.")
    A("")
    A("---")
    A("")
    A("## 7. `knowledge_ledger.py:259` 수정 검증 요약")
    A("")
    if ledger:
        A(f"- 검증 파일: `research/test_results/verify_p47_ledger_fix_20261121.json` ({ledger.get('verified_at')})")
        A(f"- 변경: `{ledger.get('change')}` (승인 범위: 한 줄 + 회귀검증)")
        A(f"- 결과: **{ledger.get('verdict')} {ledger.get('passed')}/{ledger.get('total')}**")
        for ch in ledger.get("checks", []):
            A(f"  - {ch['name']}: {'PASS' if ch.get('passed') else 'FAIL'}")
        A("- 남은 과제(지시대로 분리): 체크포인트 **이전 분**의 지연 도착은 `>=` 만으로 복구되지 않는다 → 중복 조회·재조정 설계로 분리.")
    else:
        A("- 검증 파일 없음.")
    A("")
    A("---")
    A("")
    A("## 8. 경계 — 라이브 코드 무변경")
    A("")
    v46 = bnd.get("vs_p46_baseline") or {}
    A(f"- 라이브 코드 {len(bnd.get('files',{}))}개 파일 sha1 스냅샷 2회(작업 시작·종료) → 변경 "
      f"**{(bnd.get('diff_vs_first_snapshot') or {}).get('n','—')}건**")
    A(f"- 46차 기준선과 대조: {v46.get('compared')}개 중 {v46.get('same')}개 동일, 차이 {len(v46.get('diff',{}) or {})}건")
    A("- 라이브 DB(`upbit_1m.db`, `p46_shadow.db`, `up_shadow_research.db`)는 전부 `mode=ro` 로만 열었다.")
    A("- 쓰기는 `research/.p47_shadow/`·보고서·백데이터·테스트결과뿐이다(검증 10항).")
    A("")
    A("---")
    A("")
    A("## 9. 한계")
    A("")
    A("- S1 은 **결정 지연 0** 가정이다. 3.6 의 300초 지연표가 근사이지만 실제 지연은 구간별로 113~546초까지 간다(4.3).")
    A("- S1 OOF 는 3-fold 워크포워드라 fold 마다 모델이 바뀐다. 회차 순차는 지켰지만 문턱 0.30 의 의미가 fold 간에 같지 않다.")
    A(f"- S2 는 {bias.get('receipt_verified',{}).get('rounds')}회차·양성 {bias.get('receipt_verified',{}).get('positives')}건뿐이고 "
      f"24종목 얇은 판넬이다. 건별 95% CI 폭이 2%p를 넘어 부호만 읽을 수 있다.")
    A("- 슬리피지 0.05%/side 는 **가정값**이다(실측 호가 스프레드 아님). 2x 시나리오로 악화 방향만 확인한다.")
    A("- +5%/−3%/60분 규칙은 46차와 동일하게 유지했다. 손익비 자체를 바꾸지 않았다.")
    A("- MDD 는 건별 순손익 누적(동일 비중)으로 계산했다. 실제 자본 배분·동시 보유 제약은 반영하지 않았다. "
      "같은 종목이 60분 쿨다운 뒤 다시 알릴 수 있어 보유가 겹칠 수 있고, 합계%는 건별 손익의 단순합이다.")
    A(f"- 신규 미래 경보는 성숙 {pros.get('n_matured')}건·가격 확인 {((pros.get('matured_econ') or {})).get('traded')}건뿐이라 "
      f"이 보고서의 경제성 결론에 넣지 않았다(6장 별도 표기). 성숙 건의 {pros.get('matured_unpriced')}건은 "
      f"수집 공백 때문에 체결가를 확인할 수 없었다 — 실시간 검증에는 '경보 후 60분 분봉 확보'가 별도로 필요하다.")
    A("")
    A("---")
    A("")
    A("## 10. 다음 단계")
    A("")
    A(f"1. **경보 후 60분 분봉을 확보한다.** 성숙 경보 {pros.get('n_matured')}건 중 "
      f"{pros.get('matured_unpriced')}건이 진입·청산 분봉 결측으로 가격 확인이 안 됐다. "
      "러너가 경보 종목을 다음 사이클 우선 수집 대상으로 올리거나 경보 시점에 진입가를 확정 기록해야 "
      "실시간 경제성이 검증 가능해진다(현재 로테이션 수집으로는 표본 대부분이 검증 불가).")
    A("2. **수신 지연을 먼저 줄인다**(모델 개선보다 우선). 5.1 에서 부호가 뒤집힌 원인이 결정 지연이다. "
      "러너를 수집 사이클 직후로 당기고, 종목별 최신봉 기준으로 결정하는 경로를 그대로 쓰되 "
      "이번에는 **경제성까지** 재야 한다.")
    A("3. `f_market_med60` 은 **B안(제외)** 으로 확정하는 것을 권한다. AP 손실이 0.01 수준이고 인과성 문제가 사라진다. "
      "동결 모델을 16특징으로 재생성하는 것은 승격과 별개의 정리 작업이다.")
    A("4. 신규 미래 경보가 300건 이상 성숙하면 이 코드(`--stage sequential`)를 같은 프로토콜로 다시 돌려 S2·S3 를 재판정한다. "
      "프로토콜 파일은 고정된 채로 두고, 바꿀 때는 새 버전으로 남긴다.")
    A(f"5. 경보 예산은 회차당 3건(시간당 최대 12건)보다 **일일 "
      f"{proto.get('alert_budget',{}).get('eq_budget_daily')}건** 쪽이 건당 손익·MDD 면에서 나았다(3.2: LightGBM 16특징 "
      f"{fmt(lgb16d['costs']['fee0.10_1x'].get('net_mean_pct'),3)}% vs {fmt(b16.get('net_mean_pct'),3)}%/건, "
      f"MDD {fmt(lgb16d['costs']['fee0.10_1x'].get('mdd_pct'),1)} vs {fmt(b16.get('mdd_pct'),1)}%p). "
      f"다만 알림 {lgb16d['alerts']}건뿐이라 방향 참고로만 둔다.")
    A("")
    A("## 11. 산출물")
    A("")
    A("- 중간산출: `research/.p47_shadow/{protocol_p47.json,audit.json,ab.npz,ab_causal.npz,sequential.json,bias.json,prospective.json,boundary.json}`")
    A("- 백데이터: `research/evaluation_summaries/gpt_47th_20261121.json`")
    A("- 검증: `research/test_results/verify_p47_20261121.json`")
    A("")
    A("## 12. 재현 명령")
    A("")
    A("```bash")
    A("# sklearn·lightgbm 이 있는 연구용 가상환경에서 실행한다")
    A("<WORKSPACE>/.venv_research/bin/python research/p47_lgbm_economic_eval.py --stage boundary")
    A("<WORKSPACE>/.venv_research/bin/python research/p47_lgbm_economic_eval.py --stage audit")
    A("<WORKSPACE>/.venv_research/bin/python research/p47_lgbm_economic_eval.py --stage protocol   # 없을 때만 생성(고정)")
    A("<WORKSPACE>/.venv_research/bin/python research/p47_lgbm_economic_eval.py --stage ab")
    A("<WORKSPACE>/.venv_research/bin/python research/p47_lgbm_economic_eval.py --stage sequential")
    A("<WORKSPACE>/.venv_research/bin/python research/p47_lgbm_economic_eval.py --stage bias")
    A("<WORKSPACE>/.venv_research/bin/python research/p47_lgbm_economic_eval.py --stage prospective")
    A("<WORKSPACE>/.venv_research/bin/python research/p47_lgbm_economic_eval.py --stage report")
    A("<WORKSPACE>/.venv_research/bin/python research/verify_p47.py")
    A("```")
    A("")
    A("`--stage protocol` 은 파일이 이미 있으면 다시 쓰지 않는다(고정 유지). 바꿀 때는 삭제 후 새 버전으로 남긴다.")
    A("")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(H) + "\n", encoding="utf-8")
    if verbose:
        print("wrote", REPORT_PATH, len("\n".join(H)), "chars")
    return str(REPORT_PATH)


def stage_summary(verbose=True):
    proto = load(PROTOCOL_PATH)
    seq = load(SEQ_PATH)
    # 백데이터는 집계만 — 건별 상세(alerts_detail)는 .p47_shadow/sequential.json 에 남긴다
    for smp in seq.get("samples", {}).values():
        for cell in smp.values():
            cell.pop("alerts_detail", None)
            cell.pop("base_0.10_1x", None)
    out = dict(generated_at=now_iso(), protocol_version=proto["version"], protocol_sha256=proto["sha256"],
               protocol_frozen_at=proto["frozen_at"],
               audit=load(AUDIT_PATH), ab=load(P47 / "ab.json"),
               sequential=seq, bias=load(BIAS_PATH), prospective=load(PROSP_PATH),
               boundary=load(BOUNDARY_PATH),
               ledger_fix=load(RES / "test_results" / "verify_p47_ledger_fix_20261121.json"))
    save(SUMMARY_PATH, out)
    if verbose:
        print("wrote", SUMMARY_PATH)
    return str(SUMMARY_PATH)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["audit", "protocol", "ab", "sequential", "bias", "prospective",
                             "boundary", "report", "summary", "all"])
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()
    v = not a.quiet
    if a.stage in ("boundary", "all"):
        stage_boundary(v)
        if a.stage == "boundary":
            return
    if a.stage in ("audit", "all"):
        stage_audit(v)
    if a.stage in ("protocol", "all"):
        stage_protocol(a.force, v)
    if a.stage in ("ab", "all"):
        stage_ab(v)
    if a.stage in ("sequential", "all"):
        stage_sequential(v)
    if a.stage in ("bias", "all"):
        stage_bias(v)
    if a.stage in ("prospective", "all"):
        stage_prospective(v)
    if a.stage in ("report", "all"):
        stage_report(v)
        stage_summary(v)


if __name__ == "__main__":
    main()
