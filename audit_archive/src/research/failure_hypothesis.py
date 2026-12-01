#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/failure_hypothesis.py — 25차 4순위: **실패 원장 기반 자동 가설 생성**.

GPT 제25차 §5-3 구현. 실패 원장(`failure_patterns`·`candidate_trials`의 rejected 사유)과
기존 실패 사례를 **원인 분류 → 반대 사례(성공) 비교 → 신규 가설 → 미래(검증) 검증** 순서로 돌린다.

다루는 실패 유형 (GPT 4절 그대로)
  ① T1 거래대금 증가·가격 미상승  : z_vol 급증인데 ret5 가 작은 신호의 실패 vs 성공 대조
  ② T2 가격 선상승(추격)          : 신호 직전 60분 선행상승(ret60)이 큰 경우의 실패율
  ③ T3 무거래→활성화 후 미급등     : sparse_grid 저유동성 236종목의 재활성화 후 실패
  ④ T4 기존 전략이 놓친 급등        : ACCEL·ZVOL2.5 신호가 없던 급등 사건의 5~20분 전 특징 역추적

선택편향 차단 (가장 중요)
  · **발견(discovery)** 구간에서만 특징·임계값을 고른다. 검증(validation) 구간은 임계값을 정한 뒤
    **한 번만** 평가하고, 그 결과를 그대로 기록한다(사후 재조정 금지).
  · 발견 사건과 검증 사건의 (종목, 사건시각) 교집합은 0이어야 한다(검증기에서 단언).
  · 홀드아웃(11-19)은 별도 열로 병기하되, 가설 선택에는 쓰지 않는다.

산출
  · `research/failure_hypothesis_20261120.json` (사람이 읽는 전체 근거)
  · 원장 테이블 `hypotheses`·`hypothesis_links`·`rotation_failure_links`(회차 연결)

사용
  python3 research/failure_hypothesis.py --db <state/knowledge.db> --generate
  python3 research/failure_hypothesis.py --db <원장> --status
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))

import auto_researcher as AR          # noqa: E402  (패널 로딩·조건 정의 재사용)
import sparse_grid as SG              # noqa: E402
import sparse_shards as SH            # noqa: E402  (27차 P0-B: 트랙1 통합 리더)

ENGINE_VERSION = "failure_hypothesis/1.0.0"
HYP_VERSION = "hyp/1.0.0"
OUT_JSON = RESEARCH / "failure_hypothesis_20261120.json"
SG_DB = RESEARCH / "sparse_grid.db"
PER_DAY = 10
CD = 1800

# 발견/검증/홀드아웃 구간 — 패널 날짜(day) 기준. 11-19 는 AR 의 홀드아웃과 같은 날.
SPLIT = dict(discovery=("2026-11-09", "2026-11-16"),
             validation=("2026-11-17", "2026-11-18"),
             holdout=("2026-11-19", "2026-11-19"))

# 특징 열 이름(패널 f0..f17) — 원장에 정의를 남긴다.
FN = AR.FEATURE_DEF

SCHEMA = """
CREATE TABLE IF NOT EXISTS hypotheses(
  hypothesis_id TEXT PRIMARY KEY,
  version       TEXT NOT NULL,
  market        TEXT NOT NULL,
  source_failure_type TEXT NOT NULL,      -- T1..T4
  source_bucket TEXT,                     -- failure_patterns bucket
  source_n      INTEGER,
  rationale     TEXT NOT NULL,
  spec_json     TEXT NOT NULL,            -- 검증 대상 규칙(특징·연산·임계)
  features_json TEXT NOT NULL,
  counterexamples_json TEXT,
  discovery_json TEXT,
  validation_json TEXT,
  holdout_json  TEXT,
  status        TEXT NOT NULL,            -- validated | refuted | inconclusive
  trigger_sig   TEXT,
  data_cutoff   TEXT,
  created_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS hypothesis_links(
  hypothesis_id TEXT NOT NULL,
  rotation_id   TEXT,
  run_key       TEXT,
  market        TEXT,
  at            TEXT NOT NULL,
  PRIMARY KEY(hypothesis_id, rotation_id)
);
"""


def now_s():
    return _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def ensure(c):
    c.executescript(SCHEMA)
    c.commit()


# ───────────────────────────────────────────── 패널·사건·예산
def load_panel(c, code):
    """research_panel 전체를 날짜 구간 표시와 함께 numpy 로."""
    cols = ",".join(f"f{i}" for i in range(18))
    rows = c.execute(f"select bar_ts,day,{cols},lab,net_d0,fwd_max,symbol from research_panel"
                     f" where market=? and lab>=0 order by bar_ts,symbol", (code,)).fetchall()
    if not rows:
        return None
    num = np.array([[r[0]] + list(r[2:23]) for r in rows], dtype=np.float64)  # bar_ts + 숫자 열
    day = np.array([r[1] for r in rows])
    sym = np.array([r[23] for r in rows])
    return dict(ts=num[:, 0].astype(np.int64), day=day, F=num[:, 1:19].astype(np.float32),
                lab=num[:, 19], net=num[:, 20], fwd=num[:, 21], sym=sym,
                syms=sorted(set(sym.tolist())))


def select_market(ts, sym, per_day=PER_DAY, cd=CD, subset=None):
    """@market 일 10건 + 종목별 30분 쿨다운 (online_evaluator·common_ledger 와 같은 단위)."""
    idx = np.arange(len(ts)) if subset is None else np.asarray(subset, np.int64)
    if len(idx) == 0:
        return idx
    s_int = np.unique(sym[idx], return_inverse=True)[1]
    order = np.lexsort((s_int, ts[idx]))
    last, cnt, keep = {}, {}, []
    for k in order:
        i = int(idx[k])
        t = int(ts[i])
        s = int(s_int[k])
        d = (t + 9 * 3600) // 86400
        if cnt.get(d, 0) >= per_day:
            continue
        if t - last.get(s, -10 ** 12) < cd:
            continue
        last[s] = t
        cnt[d] = cnt.get(d, 0) + 1
        keep.append(i)
    return np.array(sorted(keep), np.int64)


def in_days(day, lo, hi):
    return (day >= lo) & (day <= hi)


def spec_mask(P, spec, sub=None):
    m = np.ones(len(P["ts"]), bool) if sub is None else np.zeros(len(P["ts"]), bool)
    if sub is None:
        for s in spec:
            x = P["F"][:, int(s["col"])]
            m &= (x >= float(s["thr"])) if s["op"] == ">=" else (x <= float(s["thr"]))
        return m
    base = np.ones(len(P["ts"]), bool)
    for s in spec:
        x = P["F"][:, int(s["col"])]
        base &= (x >= float(s["thr"])) if s["op"] == ">=" else (x <= float(s["thr"]))
    m[sub] = base[sub]
    return m


def events_of(P, mask_days):
    """(종목, 사건시각) 고유 급등 사건 — 같은 종목 60분 내 lab=1 을 1사건으로."""
    out = {}
    sel = mask_days & (P["lab"] == 1)
    for s in np.unique(P["sym"][sel]):
        t = np.sort(P["ts"][sel & (P["sym"] == s)])
        keep, last = [], -10 ** 12
        for x in t:
            if int(x) - last > 3600:
                keep.append(int(x))
                last = int(x)
        out[s] = keep
    return out


def eval_rows(P, idx, n_days):
    if len(idx) == 0:
        return dict(n=0, tp=0, precision=None, mean_net=None, per_day=0.0, days=0,
                    n_events_captured=0)
    lab = P["lab"][idx]
    tp = int((lab == 1).sum())
    net = P["net"][idx]
    net = net[np.isfinite(net)]
    d = np.unique([(int(t) + 32400) // 86400 for t in P["ts"][idx]])
    return dict(n=int(len(idx)), tp=tp, precision=round(tp / len(idx), 4),
                mean_net=round(float(net.mean()), 3) if len(net) else None,
                per_day=round(len(idx) / max(1, n_days), 2), days=int(len(d)))


def base_rate(P, days):
    m = in_days(P["day"], *days)
    n = int(m.sum())
    return dict(rows=n, events=int((P["lab"][m] == 1).sum()),
                p0=round(float(P["lab"][m].mean()), 4) if n else None)


def capture(events, sig_ts_by_sym, window=3600):
    """사건이 신호로 포착됐는가(사건 60분 전~사건 시각 내 신호)."""
    cap = set()
    for s, evs in events.items():
        sig = sig_ts_by_sym.get(s)
        if sig is None or not len(sig):
            continue
        for t in evs:
            if ((sig <= t) & (sig >= t - window)).any():
                cap.add((s, int(t)))
    return cap


# ───────────────────────────────────────────── 특징 대조 도구
def compare_groups(P, mask_a, mask_b, cols):
    """두 집단의 특징 중앙값·평균 차이(가설 근거)."""
    out = {}
    for c in cols:
        a, b = P["F"][mask_a, c], P["F"][mask_b, c]
        a = a[np.isfinite(a)]
        b = b[np.isfinite(b)]
        if not len(a) or not len(b):
            continue
        out[f"f{c}"] = dict(median_a=round(float(np.median(a)), 4),
                            median_b=round(float(np.median(b)), 4),
                            mean_a=round(float(a.mean()), 4), mean_b=round(float(b.mean()), 4),
                            n_a=int(len(a)), n_b=int(len(b)))
    return out


def threshold_scan(P, base_mask, days, col, op, grid, label):
    """발견 구간에서만 임계값을 고른다: 선택 수·정밀도·기저율 대비 lift 로 최선 하나."""
    m_days = in_days(P["day"], *days)
    bm = base_mask & m_days
    p0 = float(P["lab"][m_days].mean()) if m_days.any() else None
    best = None
    for thr in grid:
        x = P["F"][:, col]
        m = bm & ((x >= thr) if op == ">=" else (x <= thr))
        idx = np.flatnonzero(m)
        if len(idx) < 30:
            continue
        k = int((P["lab"][idx] == 1).sum())
        prec = k / len(idx)
        # 최소 표본·lift 조건을 만족하는 후보 중 lift 최대
        cand = dict(col=col, op=op, thr=float(thr), label=label, n=int(len(idx)), tp=k,
                    precision=round(prec, 4), base_rate=p0,
                    lift=round(prec / p0, 3) if p0 else None)
        if best is None or (cand["lift"] or 0) > (best["lift"] or 0):
            best = cand
    return best


# ───────────────────────────────────────────── T1·T2·T4 (continuous 패널)
def analyse_continuous(c, code, P):
    d_days, v_days, h_days = SPLIT["discovery"], SPLIT["validation"], SPLIT["holdout"]
    F = P["F"]
    zvol_sig = (F[:, 8] >= 2.5) & (F[:, 0] < 0.01)      # 거래대금 Z≥2.5 인데 5분 수익 <1%
    out = {}
    # ── T1: 거래대금 증가·가격 미상승 — 실패(FP) vs 성공(TP) 특징 대조
    md = in_days(P["day"], *d_days)
    tp = zvol_sig & (P["lab"] == 1) & md
    fp = zvol_sig & (P["lab"] == 0) & md
    cols = [9, 11, 3, 10, 15, 16, 13]
    cmp = compare_groups(P, fp, tp, cols)
    # 성공(TP)이 실패(FP)보다 **두드러지게 높은** 특징을 가설 조건으로 삼는다(발견 구간 한정).
    best = None
    for col, key in ((11, "dist_high60"), (9, "vcontract"), (3, "ret60")):
        cm = cmp.get(f"f{col}")
        # 성공(TP) 집단의 중앙값이 실패(FP)보다 **높은** 특징만 후보로 삼는다(가설 문장과 일치).
        if cm and not (cm["median_b"] > cm["median_a"]):
            continue
        grid = ([-0.02, -0.01, 0.0, 0.01] if col == 11 else
                [1.0, 1.2, 1.5] if col == 9 else [0.0, 0.01, 0.02, 0.03])
        cand = threshold_scan(P, zvol_sig, d_days, col, ">=", grid, key)
        # 발견 구간에서 기저율 대비 우위(lift>1)가 없으면 가설로 삼지 않는다(과적합 방지).
        if cand and (cand["lift"] or 0) > 1.0 and (best is None or cand["lift"] > (best["lift"] or 0)):
            best = cand
    out["T1"] = dict(failure_type="거래대금 증가·가격 미상승",
                     source_bucket="precision_not_above_baseline",
                     discovery=dict(tp_rows=int(tp.sum()), fp_rows=int(fp.sum()),
                                    feature_compare=cmp, chosen=best),
                     hypothesis=("거래대금 급증(z≥2.5)·가격 미상승 신호는 직전 60분 고점 근접/변동성 "
                                 "수축 상태에 따라 결과가 갈린다 — 성공 집단이 유의하게 높은 특징을 조건으로 추가"
                                 if best else "발견 구간에서 표본 30건 이상 조건을 만족하는 특징을 찾지 못함"))
    # ── T2: 가격 선상승(추격) — ret60 구간별 실패율
    rows = []
    for lo, hi in ((-1.0, 0.0), (0.0, 0.01), (0.01, 0.03), (0.03, 0.06), (0.06, 0.15)):
        m = md & zvol_sig & (F[:, 3] >= lo) & (F[:, 3] < hi)
        n = int(m.sum())
        if n == 0:
            continue
        rows.append(dict(ret60_range=[lo, hi], n=n, tp=int((P["lab"][m] == 1).sum()),
                         precision=round(float(P["lab"][m].mean()), 4)))
    base_t2 = next((r["precision"] for r in rows if r["ret60_range"][0] == 0.0), None)
    chase = [r for r in rows if r["ret60_range"][0] >= 0.03]
    chase_w = (sum(r["n"] * r["precision"] for r in chase) / sum(r["n"] for r in chase)
               if chase else None)
    out["T2"] = dict(failure_type="가격 선상승(추격)",
                     source_bucket="precision_not_above_baseline",
                     discovery=dict(by_ret60=rows,
                                    flat_precision=base_t2,
                                    chase_precision=None if chase_w is None else round(chase_w, 4),
                                    chase_rows=sum(r["n"] for r in chase)),
                     hypothesis=("신호 직전 60분 선행상승(ret60≥3%)을 배제하면 정밀도가 오른다 — "
                                 "추격 신호를 제거하는 조건을 추가" if chase_w is not None and base_t2 is not None
                                 and chase_w < base_t2 else "추격 구간의 실패율 차이가 발견 구간에서 확인되지 않음"))
    # ── T4: 기존 전략이 놓친 급등의 5~20분 전 역추적
    accel = (F[:, 0] >= 0.02) & (F[:, 0] >= 2 * F[:, 16])
    sig_ts = {}
    for s in np.unique(P["sym"]):
        sel = (P["sym"] == s) & (accel | ((F[:, 8] >= 2.5) & (F[:, 0] >= 0.01)))
        sig_ts[s] = P["ts"][sel]
    ev_d = events_of(P, md)
    cap_d = capture(ev_d, sig_ts)
    missed = [(s, t) for s, evs in ev_d.items() for t in evs if (s, t) not in cap_d]
    # 5~20분 전 행: 같은 종목, t-20분 ≤ 행 ≤ t-5분
    pre_rows = []
    for s, t in missed:
        m = (P["sym"] == s) & (P["ts"] >= t - 1200) & (P["ts"] <= t - 300)
        pre_rows.extend(np.flatnonzero(m).tolist())
    pre = np.array(sorted(set(pre_rows)), np.int64)
    # 대조군: 발견 구간의 비사건 행(같은 종목·같은 시간대 분포를 크게 벗어나지 않게 단순 무작위)
    rng = np.random.default_rng(25)
    pool = np.flatnonzero(md & (P["lab"] == 0))
    ctrl = rng.choice(pool, size=min(len(pool), max(len(pre) * 5, 500)), replace=False)
    cmp4 = compare_groups(P, pre, ctrl, [15, 9, 11, 14, 8])
    # 사건 전 특징 중 사건 쪽이 유의하게 큰 특징을 조건으로
    # 사건 전 특징의 **중앙값**을 임계로 삼는다(전역 스캔이 아니라 사건 전 분포에서 유도).
    #   · 사건 전(pre) 중앙값이 대조군(ctrl)보다 큰 특징만 후보
    #   · 임계 = round(pre 중앙값, 2) → 같은 사건에서 재검증하지 않고, 별도 검증 구간에서만 평가
    best4 = None
    for col, key in ((15, "tv5_share"), (9, "vcontract"), (14, "up_frac10"), (11, "dist_high60")):
        cm = cmp4.get(f"f{col}")
        if not cm or not (cm["median_a"] > cm["median_b"]):
            continue
        thr = round(float(cm["median_a"]), 2)
        m = (P["F"][:, col] >= thr) & in_days(P["day"], *d_days)
        n = int(m.sum())
        if n < 30:
            continue
        k = int((P["lab"][m] == 1).sum())
        # 발견 구간에서 '놓친 사건'을 이 조건이 얼마나 덮는가(사건 전 5~20분 창)
        cov = int(np.isin(pre, np.flatnonzero(m)).sum())
        cand = dict(col=col, op=">=", thr=thr, label=key, n=n, tp=k,
                    precision=round(k / n, 4),
                    base_rate=round(float(P["lab"][in_days(P["day"], *d_days)].mean()), 4),
                    pre_event_coverage=round(cov / max(1, len(pre)), 3),
                    derivation="pre_event_median")
        if (cand["pre_event_coverage"] >= 0.5 and (cand["precision"] or 0) > (cand["base_rate"] or 1)) \
           and (best4 is None or (cand["pre_event_coverage"], cand["precision"]) >
                (best4["pre_event_coverage"], best4["precision"])):
            best4 = cand
    out["T4"] = dict(failure_type="기존 전략이 놓친 급등(5~20분 전 역추적)",
                     source_bucket="missed_surge",
                     discovery=dict(events=int(sum(len(v) for v in ev_d.values())),
                                    captured=len(cap_d), missed=len(missed),
                                    pre_rows=int(len(pre)),
                                    feature_compare=cmp4, chosen=best4,
                                    missed_examples=[(s, int(t)) for s, t in missed[:10]]),
                     hypothesis=("기존 전략이 놓친 급등은 사건 5~20분 전 거래대금 비중(tv5_share)·"
                                 "거래대금 Z·양봉 비율·고점 근접이 대조군보다 높다 — 이 특징을 선행 조건으로"
                                 if best4 else "사건 전 공통 특징을 발견 구간에서 확정하지 못함"))
    return out


# ───────────────────────────────────────────── T3 (sparse 저유동성 236종목)
def analyse_sparse(code_unused=None):
    """무거래→재활성화 후 미급등(s0).

    27차 P0-B: `sparse_grid.db` 의 `pg_panel` 직접 읽기 → 트랙1 통합 리더
    `sparse_shards.open_panel(readonly=True)` 의 `panel_view_all` 로 전환했다.
    프루닝 뒤에도 아카이브 샤드가 같은 뷰로 합쳐지므로 결과가 1:1 로 같다.
    """
    sg = SH.open_panel(readonly=True)
    out = dict(failure_type="무거래→활성화 후 미급등", source_bucket="low_liquidity_reactivation")
    try:
        dev = [r[0] for r in sg.execute("select market from pg_markets order by market")]  # 전체 302 — continuous 66 은 A 집합으로 제외
        try:
            A = set(json.loads((RESEARCH / "common_ledger_populations_dev_20261120.json").read_text()).get("A") or [])
        except Exception:
            A = set()
        lo, hi = SG.ep("2026-11-09 07:00"), SG.ep("2026-11-17 00:00")     # discovery
        vo, vh = SG.ep("2026-11-17 00:00"), SG.ep("2026-11-19 00:00")     # validation
        rows_d, rows_v = [], []
        for m in dev:
            if m in A:
                continue
            cur = sg.execute("select minute_ts,coalesce(observed_close,-1),is_no_trade,"
                             "coalesce(minutes_since_last_trade,-1),coalesce(turnover_5m,-1),"
                             "coalesce(turnover_60m,-1),coalesce(lab,-1) from panel_view_all"
                             " where market=? and \"window\"='dev' and minute_ts>=? and minute_ts<?"
                             " order by minute_ts", (m, lo, hi)).fetchall()
            if not cur:
                continue
            arr = np.array(cur, float)
            arr[arr == -1] = np.nan
            rows_d.append(_sparse_feats(arr))
        # validation 창은 별도 조회(hold 창 1일 + 11-17~18 은 dev 창 포함이므로 dev 안에서 잘라 쓴다)
        # → dev 창(11-09~11-18)이 11-17 을 포함하므로 위 루프에서 라벨만 잘라 쓴다.
        if not rows_d:
            out.update(discovery=dict(rows=0), hypothesis="sparse 패널을 읽지 못함", validation=None)
            return out
        D = {k: np.concatenate([r[k] for r in rows_d]) for k in rows_d[0]}
        react = D["reactivate"] & np.isfinite(D["lab"]) & (D["px15"] <= 0.01)
        n = int(react.sum())
        p0 = float(np.nanmean(D["lab"][np.isfinite(D["lab"])])) if np.isfinite(D["lab"]).any() else None
        prec = float(np.nanmean(D["lab"][react])) if n else None
        # 지속성 조건: 최근 15분 중 체결 분 5개 이상 + 거래대금 5분 증가 지속
        persist = react & (D["act15"] >= 5) & (D["tv_up"] >= 2)
        n2 = int(persist.sum())
        prec2 = float(np.nanmean(D["lab"][persist])) if n2 else None
        out["discovery"] = dict(rows=int(len(D["lab"])), base_rate=p0,
                                reactivation_rows=n, reactivation_precision=prec,
                                with_persistence=n2, with_persistence_precision=prec2,
                                note="discovery=2026-11-09~11-16 (sparse dev 창 안에서 날짜로 절단)")
        out["hypothesis"] = ("무거래→재활성화 신호는 '최근 15분 체결 분 5개 이상 + 5분 거래대금 2회 연속 증가'"
                             " 조건을 함께 걸 때 급등률이 기저율보다 높다" if (prec2 is not None and p0 is not None
                                                                        and prec2 > p0)
                             else "재활성화·지속성 조건의 급등률 우위가 발견 구간에서 확인되지 않음")
    finally:
        sg.close()
    return out


def _sparse_feats(arr):
    """sparse 한 종목 배열 → 재활성화·지속성 특징."""
    ts, px, no_trade, gap, tv5, tv60, lab = (arr[:, i] for i in range(7))
    n = len(arr)
    traded = np.isfinite(px)
    act15 = np.array([traded[max(0, i - 14):i + 1].sum() for i in range(n)], float)
    gap_prev = np.concatenate([np.full(30, np.nan), gap[:-30]])
    react = (gap <= 2) & (gap_prev >= 10) & traded          # 무거래 간격 축소 + 실제 체결
    up = np.zeros(n)
    ok = np.isfinite(tv5)
    up[1:] = (ok[1:] & ok[:-1] & (tv5[1:] > tv5[:-1])).astype(float)
    tv_up = np.array([up[max(0, i - 4):i + 1].sum() for i in range(n)], float)
    px15 = np.full(n, np.nan)
    px15[15:] = px[15:] / np.maximum(px[:-15], 1e-12) - 1.0
    return dict(ts=ts, lab=lab, reactivate=react, act15=act15, tv_up=tv_up,
                px15=np.nan_to_num(px15, nan=9.0), gap=gap, traded=traded)


# ───────────────────────────────────────────── 검증(구간 고정)
def validate_continuous(P, spec, days):
    m_days = in_days(P["day"], *days)
    m = spec_mask(P, spec) & m_days
    idx = np.flatnonzero(m)
    sel = select_market(P["ts"], P["sym"], PER_DAY, CD, subset=idx)
    n_days = len(set(P["day"][m_days].tolist()))
    res = eval_rows(P, sel, n_days)
    res["selected_raw"] = int(len(idx))
    br = base_rate(P, days)
    res["base_rate"] = br["p0"]
    res["lift"] = round(res["precision"] / br["p0"], 3) if (res["precision"] is not None and br["p0"]) else None
    # 기존 전략 대비 추가 포착: 이 구간의 급등 사건 중 ACCEL/ZVOL 이 놓친 사건을 이 규칙이 잡는가
    F = P["F"]
    accel = (F[:, 0] >= 0.02) & (F[:, 0] >= 2 * F[:, 16])
    zvol = (F[:, 8] >= 2.5) & (F[:, 0] >= 0.01)
    sig = {}
    for s in np.unique(P["sym"]):
        sig[s] = P["ts"][(P["sym"] == s) & (accel | zvol) & m_days]
    ev = events_of(P, m_days)
    cap_old = capture(ev, sig)
    sel_set = np.zeros(len(P["ts"]), bool)
    sel_set[sel] = True
    hyp_ts = {s: P["ts"][(P["sym"] == s) & sel_set] for s in np.unique(P["sym"])}
    cap_new = capture(ev, hyp_ts)
    missed = {(s, t) for s, evs in ev.items() for t in evs} - cap_old
    add = missed & cap_new
    res["events"] = dict(total=int(sum(len(v) for v in ev.values())), captured_old=len(cap_old),
                         captured_new=len(cap_new), missed_by_old=len(missed), additional=len(add),
                         additional_rate=round(len(add) / len(missed), 4) if missed else None,
                         examples=sorted([(s, int(t)) for s, t in list(add)[:5]]))
    return res


def validate_sparse(spec_cols=None):
    """sparse 재활성화 가설의 검증 구간(11-17~11-18). 발견과 같은 파일·다른 날짜."""
    sg = SH.open_panel(readonly=True)
    try:
        try:
            A = set(json.loads((RESEARCH / "common_ledger_populations_dev_20261120.json").read_text()).get("A") or [])
        except Exception:
            A = set()
        lo, hi = SG.ep("2026-11-17 00:00"), SG.ep("2026-11-19 00:00")
        rows = []
        for (m,) in [(r[0],) for r in sg.execute("select market from pg_markets order by market")]:
            if m in A:
                continue
            cur = sg.execute("select minute_ts,coalesce(observed_close,-1),is_no_trade,"
                             "coalesce(minutes_since_last_trade,-1),coalesce(turnover_5m,-1),"
                             "coalesce(turnover_60m,-1),coalesce(lab,-1) from panel_view_all"
                             " where market=? and \"window\"='dev' and minute_ts>=? and minute_ts<?"
                             " order by minute_ts", (m, lo, hi)).fetchall()
            if not cur:
                continue
            arr = np.array(cur, float)
            arr[arr == -1] = np.nan
            rows.append((m, arr))
        if not rows:
            return dict(rows=0)
        tot = np.concatenate([a[:, 6] for _, a in rows])
        fin = np.isfinite(tot)
        p0 = float(np.nanmean(tot[fin])) if fin.any() else None
        nreact = 0
        nlab = 0
        ntp = 0
        npers = 0
        ntp_pers = 0
        for m, arr in rows:
            f = _sparse_feats(arr)
            react = f["reactivate"] & np.isfinite(f["lab"]) & (f["px15"] <= 0.01)
            pers = react & (f["act15"] >= 5) & (f["tv_up"] >= 2)
            nreact += int(react.sum())
            nlab += int(np.isfinite(f["lab"][react]).sum())
            ntp += int(np.nansum(f["lab"][react]))
            npers += int(pers.sum())
            ntp_pers += int(np.nansum(f["lab"][pers]))
        return dict(window="2026-11-17~2026-11-18", rows=int(len(tot)), base_rate=p0,
                    reactivation_rows=nreact, reactivation_tp=ntp,
                    reactivation_precision=round(ntp / nlab, 4) if nlab else None,
                    persistence_rows=npers, persistence_tp=ntp_pers,
                    persistence_precision=round(ntp_pers / npers, 4) if npers else None,
                    lift=round((ntp_pers / npers) / p0, 3) if (npers and p0) else None)
    finally:
        sg.close()


# ───────────────────────────────────────────── 가설 생성·저장
def _id(prefix, payload):
    return prefix + hashlib.sha1(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()[:10].upper()


def generate(c, code="UP", out_path=OUT_JSON, quiet=False):
    t0 = time.monotonic()
    ensure(c)
    P = load_panel(c, code)
    if P is None:
        return dict(status="no_panel", hypotheses=[])
    cont = analyse_continuous(c, code, P)
    sparse3 = analyse_sparse()
    hyps = []
    # T1·T2·T4 → 규칙 spec (T1·T4 는 단일 특징 조건, T2 는 '추격 배제')
    for tag in ("T1", "T2", "T4"):
        a = cont[tag]
        chosen = a["discovery"].get("chosen")
        if tag == "T2":
            # 발견 구간의 방향에 따라 가설이 갈린다.
            #  · 추격(3%↑)이 더 나빴다 → '추격 배제'(ret60 ≤ 3%)
            #  · 추격이 더 좋았다(=기존 게이트가 추격을 버려서 놓쳤다) → '추격 구간 포함'(3~6%)
            d = a["discovery"]
            spec = []
            if d.get("chase_precision") is not None and d.get("flat_precision") is not None:
                if d["chase_precision"] < d["flat_precision"]:
                    spec = [dict(col=8, op=">=", thr=2.5, desc="거래대금 Z≥2.5"),
                            dict(col=0, op="<=", thr=0.01, desc="5분 수익 ≤1%(가격 미상승)"),
                            dict(col=3, op="<=", thr=0.03, desc="60분 선행상승 ≤3% (추격 배제)")]
                    a["hypothesis"] = "추격 신호를 배제하면 정밀도가 오른다"
                else:
                    spec = [dict(col=8, op=">=", thr=2.5, desc="거래대금 Z≥2.5"),
                            dict(col=0, op="<=", thr=0.01, desc="5분 수익 ≤1%(가격 미상승)"),
                            dict(col=3, op=">=", thr=0.03, desc="60분 선행상승 ≥3% (추격 구간 포함)"),
                            dict(col=3, op="<=", thr=0.06, desc="60분 선행상승 ≤6% (과열 제외)")]
                    a["hypothesis"] = ("실패 유형 ②의 통념과 반대로, 발견 구간에서 추격(3~6%) 신호의 정밀도가 "
                                       "횡보 신호보다 높다 — 기존 게이트가 '추격 배제'로 버린 구간이 오히려 실패 원인")
        elif chosen:
            base = ([dict(col=8, op=">=", thr=2.5, desc="거래대금 Z≥2.5"),
                     dict(col=0, op="<=", thr=0.01, desc="5분 수익 ≤1%(가격 미상승)")]
                    if tag == "T1" else
                    [dict(col=3, op="<=", thr=0.03, desc="60분 선행상승 ≤3%(추격 아님)")])
            spec = base + [dict(col=chosen["col"], op=chosen["op"], thr=chosen["thr"],
                                desc=chosen["label"])]
        else:
            spec = []
        if not spec:
            hyps.append(dict(tag=tag, spec=None, status="inconclusive",
                             hypothesis=a["hypothesis"], discovery=a["discovery"],
                             validation=None, holdout=None, rationale=a["failure_type"]))
            continue
        v = validate_continuous(P, spec, SPLIT["validation"])
        h = validate_continuous(P, spec, SPLIT["holdout"])
        # 검증 표본: 검증 구간 2일 × @market 10건 = 최대 20건 → 최소 10건이면 판정(사전 고정 규칙)
        status = "validated" if (v["precision"] is not None and v["base_rate"] is not None
                                 and v["precision"] > v["base_rate"] * 1.2 and v["n"] >= 10) else "refuted"
        hyps.append(dict(tag=tag, spec=spec, status=status, hypothesis=a["hypothesis"],
                         discovery=a["discovery"], validation=v, holdout=h,
                         rationale=a["failure_type"]))
    # T3 · sparse
    sv = validate_sparse()
    d3 = sparse3.get("discovery") or {}
    ok3 = (sv.get("persistence_precision") is not None and sv.get("base_rate") is not None
           and sv["persistence_precision"] > sv["base_rate"] * 1.2)
    hyps.append(dict(tag="T3", spec=None if not ok3 else [dict(feat="reactivate+persist",
                                                              desc="무거래 간격 축소 + 최근 15분 체결 5분↑ + 거래대금 5분 증가 2회↑")],
                     status="validated" if ok3 else "refuted", hypothesis=sparse3.get("hypothesis"),
                     discovery=d3, validation=sv, holdout=None,
                     rationale=sparse3.get("failure_type")))
    # 실패 원장 근거(어떤 실패가 이 가설을 불렀는가)
    buckets = dict(c.execute("select bucket, count(*) from failure_patterns where market=? and"
                             " dimension='gate' group by bucket order by 2 desc", (code,)).fetchall())
    reasons = dict(c.execute("select reason, count(*) from candidate_trials where market=?"
                             " group by reason order by 2 desc", (code,)).fetchall())
    rows = []
    for h in hyps:
        hid = _id("HYP25_", [h["tag"], h["spec"]])
        spec = h["spec"] or []
        features = dict(feature_def=FN, spec=spec,
                        discovery_period=SPLIT["discovery"], validation_period=SPLIT["validation"],
                        holdout_period=SPLIT["holdout"])
        counter = []
        if h.get("validation") and h["validation"].get("n"):
            v = h["validation"]
            counter.append(dict(type="validation_false_positives",
                                n=(v["n"] - v["tp"]) if v.get("n") else None,
                                note="검증 구간에서 조건을 만족했지만 급등하지 않은 신호 수(반례 규모)"))
        if h.get("discovery", {}).get("missed_examples"):
            counter.append(dict(type="events_still_missed", examples=h["discovery"]["missed_examples"][:5]))
        trigger = hashlib.sha1(json.dumps([code, h["tag"], buckets, reasons, spec],
                                          sort_keys=True).encode()).hexdigest()[:16]
        c.execute("""insert or replace into hypotheses
          (hypothesis_id,version,market,source_failure_type,source_bucket,source_n,rationale,
           spec_json,features_json,counterexamples_json,discovery_json,validation_json,holdout_json,
           status,trigger_sig,data_cutoff,created_at)
          values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (hid, HYP_VERSION, code, h["tag"], h.get("rationale"), int((buckets or {}).get(
                      "precision_not_above_baseline", 0)),
                   h["hypothesis"] or "", json.dumps(spec, ensure_ascii=False),
                   json.dumps(features, ensure_ascii=False),
                   json.dumps(counter, ensure_ascii=False, default=str),
                   json.dumps(h.get("discovery"), ensure_ascii=False, default=str),
                   json.dumps(h.get("validation"), ensure_ascii=False, default=str),
                   json.dumps(h.get("holdout"), ensure_ascii=False, default=str),
                   h["status"], trigger, SPLIT["discovery"][1], now_s()))
        rows.append(dict(hypothesis_id=hid, tag=h["tag"], status=h["status"], spec=spec,
                         source_failure_type=h["tag"], rationale=h.get("rationale"),
                         discovery=h.get("discovery"), validation=h.get("validation"),
                         holdout=h.get("holdout"), hypothesis=h["hypothesis"],
                         counterexamples=counter))
    c.commit()
    doc = dict(engine=ENGINE_VERSION, version=HYP_VERSION, market=code, generated_at=now_s(),
               split=SPLIT, feature_def=FN, failure_ledger=dict(buckets=buckets, trial_reasons=reasons),
               hypotheses=rows, sec=round(time.monotonic() - t0, 2),
               note=("발견 구간에서 고른 특징·임계값을 검증 구간에서 1회만 평가했다. "
                     "검증 결과가 나쁜 가설도 그대로 남긴다(refuted)."))
    Path(out_path).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str))
    if not quiet:
        print(json.dumps(dict(generated=len(rows), sec=doc["sec"],
                              status=[(r["tag"], r["status"]) for r in rows]), ensure_ascii=False))
    return doc


def link_rotation(c, code, rotation_id, run_key, generate_hyp=True, out_path=OUT_JSON):
    """회차의 실패를 실패 유형별로 묶어 큐에 남기고, 가설이 있으면 id 를 연결한다.

    가설 생성은 **run_key 가 바뀔 때만** 한다(같은 입력으로 30분마다 재생성하지 않는다).
    """
    ensure(c)
    reasons = (dict(c.execute("select coalesce(reason,'passed'), count(*) from candidate_trials"
                              " where run_key=? group by 1 order by 1", (run_key,)).fetchall())
               if run_key else {})
    total = sum(reasons.values())
    links = []
    for bucket, n in reasons.items():
        # 41차 P0-B(B): 같은 run_key 의 재실행이 **원장 중복 행**을 만들지 않도록 링크 키를
        #   run_key 기준으로 한다(이전에는 rotation_id 기준 → 재실행마다 새 행). run_key 가 없으면 종전대로.
        lid = _id("FL_", [code, run_key or rotation_id, bucket])
        sample = [r[0] for r in c.execute("select rule_id from candidate_trials where run_key=? and"
                                          " reason=? limit 5", (run_key, bucket))]
        c.execute("""insert or replace into rotation_failure_links
          (link_id,rotation_id,market,run_key,source_bucket,n_failures,sample_rules_json,
           hypothesis_id,note,updated_at) values(?,?,?,?,?,?,?,?,?,?)""",
                  (lid, rotation_id, code, run_key, bucket, int(n),
                   json.dumps(sample, ensure_ascii=False), None,
                   "회차 실패 → 실패 유형 큐", now_s()))
        links.append(dict(link_id=lid, bucket=bucket, n=int(n)))
    hyp = None
    if generate_hyp and run_key:
        # 같은 run_key 로는 한 번만 생성한다(30분마다 같은 분석을 반복하지 않는다).
        prev = c.execute("select hypothesis_id from hypothesis_links where run_key=? limit 1",
                         (run_key,)).fetchone()
        doc = None if prev else generate(c, code, out_path=out_path, quiet=True)
        if prev:
            hyp = prev[0]
        best = None
        for r in (doc or {}).get("hypotheses", []):
            if r["status"] == "validated":
                best = r["hypothesis_id"]
                break
        if best is None and (doc or {}).get("hypotheses"):
            best = doc["hypotheses"][0]["hypothesis_id"]
        hyp = best
        if hyp:
            for l in links:
                c.execute("update rotation_failure_links set hypothesis_id=? where link_id=?",
                          (hyp, l["link_id"]))
            c.execute("insert or replace into hypothesis_links(hypothesis_id,rotation_id,run_key,market,at)"
                      " values(?,?,?,?,?)", (hyp, rotation_id, run_key, code, now_s()))
    c.commit()
    return dict(total_failures=int(total), buckets=links, hypothesis_id=hyp,
                note=("신규 실패 없음" if not reasons else "실패 유형별 큐 기록 + 가설 연결"))


def status(db, code="UP"):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
    try:
        try:
            rows = c.execute("select hypothesis_id,source_failure_type,status,rationale,created_at"
                             " from hypotheses where market=? order by created_at desc", (code,)).fetchall()
        except sqlite3.Error:
            rows = []
    finally:
        c.close()
    return dict(engine=ENGINE_VERSION, hypotheses=[dict(zip(
        ("hypothesis_id", "source_failure_type", "status", "rationale", "created_at"), r)) for r in rows])


def main(argv=None):
    ap = argparse.ArgumentParser(description="실패 원장 기반 자동 가설 생성")
    ap.add_argument("--db", default=str(RESEARCH / "knowledge.db"))
    ap.add_argument("--market", default="UP")
    ap.add_argument("--generate", action="store_true")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--out", default=str(OUT_JSON))
    a = ap.parse_args(argv)
    code = AR.ALIAS.get(a.market.lower(), a.market)
    if a.status:
        print(json.dumps(status(a.db, code), ensure_ascii=False, default=str))
        return 0
    c = sqlite3.connect(a.db, timeout=30)
    c.execute("PRAGMA busy_timeout=15000")
    try:
        doc = generate(c, code, out_path=Path(a.out))
    finally:
        c.close()
    print(json.dumps(dict(generated=len(doc["hypotheses"]), sec=doc.get("sec"),
                          out=a.out), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
