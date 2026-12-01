#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/leading_accel.py — 25차 5순위: **거래대금 선행 가속** 최초 실험.

질문(GPT 25차 §5-4): 가격이 아직 크게 오르지 않은 상태에서 거래대금 증가가 **먼저** 나타나고,
그 뒤 실제 급등으로 이어지는 반복 패턴이 있는가?

유니버스 분리 (필수 — 한쪽 기준을 다른 쪽에 그대로 적용하지 않는다)
  A. continuous 66종목  : 1·3·5·15분 거래대금 증가율, 증가 지속성, 가격 변화 대비 거래대금 증가 속도,
                          변동성 압축, BTC 대비 상대 활성화
  B. sparse 236종목     : 무거래 간격 감소, 최근 거래 발생 분 증가, 거래대금 증가 지속성,
                          가격 상승 전 누적 거래 활동  (`sparse_grid.db` mode=ro)

선행 인정 조건 (전 유니버스 공통)
  · 신호 시점 t 의 특징은 **t 이하 데이터만**으로 계산한다(트레일링).
  · 이미 가격이 오른 뒤의 거래대금 증가는 선행 신호가 아니다 → **ret5≤0.5%·ret15≤1.0%·ret60≤3%**
    를 만족하는 행만 후보로 인정한다(상승 시작 이전).
  · 결과(라벨)는 신호 이후 60봉 +5% / -3% (왕복 0.20% 차감) — 기존 전략과 같은 정의.

공정 비교
  · 같은 시장·같은 구간·같은 **@market 10/day + 종목 30분 쿨다운**에서 ACCEL·ZVOL2.5 와 비교.
  · 발견(dev: 11-09~11-19)에서만 임계값을 고르고, 홀드(hold: 11-19~11-20) 한 구간에서 1회 평가.
  · 유효 후보 0개면 **0개로 보고**한다(기준 완화 금지).

산출: research/leading_accel_20261120.json

사용
  python3 research/leading_accel.py                # A·B 전체
  python3 research/leading_accel.py --universe A
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))

import sparse_grid as SG               # noqa: E402
import sparse_shards as SH             # noqa: E402  (27차 P0-B: 트랙1 통합 리더)
import online_evaluator as OE          # noqa: E402
import common_ledger as CL             # noqa: E402  (예산·사건 정의 재사용)
import failure_hypothesis as FH        # noqa: E402  (select_market 재사용)

ENGINE_VERSION = "leading_accel/1.0.0"
GRID_VERSION = "leadgrid/1.0.0"
FEAT_VERSION = "leadfeat/1.0.0"
OUT_JSON = RESEARCH / "leading_accel_20261120.json"
OP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
SG_DB = RESEARCH / "sparse_grid.db"
POP_JSON = RESEARCH / "common_ledger_populations_dev_20261120.json"

WINDOWS = dict(dev=("2026-11-09 07:00", "2026-11-19 00:00"),
               hold=("2026-11-19 00:00", "2026-11-20 00:00"))
PER_DAY, CD = 10, 1800
TP, SL, HOLD = 0.05, 0.03, 60
FEE_PCT = 0.20

FEAT_DEF_A = dict(
    g1="log((1분 거래대금+1)/(직전 60분 중앙값+1))",
    g3="log((3분 합/3+1)/(직전 60분 중앙값+1))",
    g5="log((5분 합/5+1)/(직전 60분 중앙값+1))",
    g15="log((15분 합/15+1)/(직전 60분 중앙값+1))",
    accel="g5 - g15 (짧은 창이 긴 창보다 얼마나 뜨거운가)",
    persist="최근 5분 중 1분 거래대금 > 1.5×기준 인 분의 비율",
    tpv="g5 / (|ret5|×100 + 0.2) — 가격 변화 대비 거래대금 증가 속도",
    vc="std(log ret 15분) / std(log ret 60분) — 변동성 압축(작을수록 압축)",
    relbtc="5분 거래대금 z(종목) − z(BTC) — BTC 대비 상대 활성화",
    guard="ret5≤0.5%, ret15≤1.0%, ret60≤3% (가격 상승 시작 이전)",
)
FEAT_DEF_B = dict(
    gap_shrink="무거래 간격 감소: 지금 minutes_since_last_trade ≤3 이고 30분 전 ≥10",
    act15="최근 15분 중 실제 체결 분 수",
    act_ratio="act15/15 − act45/45 (최근 15분 활성도 − 그 이전 45분 활성도)",
    persist="최근 5분 중 5분 거래대금이 직전 분보다 증가한 횟수",
    cumact30="최근 30분 누적 실제 체결 분",
    tvg="5분 거래대금 / 직전 60분 중앙값(무거래 0 포함)",
    guard="가격 15분 변동 ≤1%, 60분 ≤3% (가격 상승 시작 이전) + 신호 분 실제 체결",
)


def ep(s):
    return SG.ep(s)


def load_A_symbols():
    try:
        return sorted(json.loads(POP_JSON.read_text())["A"])
    except Exception:
        raise SystemExit("A 모집단 목록(populations JSON)이 필요합니다")


def load_B_symbols():
    try:
        A = set(json.loads(POP_JSON.read_text())["A"])
    except Exception:
        A = set()
    op = sqlite3.connect(f"file:{OP_DB}?mode=ro", uri=True)
    allm = {r[0] for r in op.execute("select distinct market from candles_1m")}
    op.close()
    return sorted(allm - A)


# ───────────────────────────────────────────── A: continuous 특징
def feats_A(A, r5_btc=None):
    ts, o, h, l, c, v, tv = A["ts"], A["o"], A["h"], A["l"], A["c"], A["v"], A["tv"]
    n = len(ts)
    i = np.arange(60, n)
    if len(i) == 0:
        return None
    pv = np.concatenate([[0.0], np.cumsum(tv)])
    lr = np.diff(np.log(np.maximum(c, 1e-12)))
    p1 = np.concatenate([[0.0], np.cumsum(lr)])
    p2 = np.concatenate([[0.0], np.cumsum(lr * lr)])
    tv1 = tv[i]
    tv3 = pv[i + 1] - pv[i - 2]
    tv5 = pv[i + 1] - pv[i - 4]
    tv15 = pv[i + 1] - pv[i - 14]
    # 직전 60분 중앙값(현재 5분 창은 제외: i-64..i-5)
    from numpy.lib.stride_tricks import sliding_window_view as swv
    # 직전 60분 중앙값(현재 5분 창 제외): tv[i-64] .. tv[i-5]
    #   i<64 인 구간은 창이 데이터 시작에 걸리므로 그 4행만 개별 계산한다(운영 compute_feats 와 같은 취지).
    base = np.empty(len(i))
    full = i >= 64
    if full.any():
        tvu = np.concatenate([np.zeros(64), tv])
        win60 = swv(tvu, 60)[i[full]][:, :55]     # tvu[i:i+60] = tv[i-64 : i-4]
        base[full] = np.median(win60, axis=1)
    for j in np.flatnonzero(~full):
        a0 = max(0, int(i[j]) - 64)
        base[j] = np.median(tv[a0:int(i[j]) - 4]) if int(i[j]) - 4 > a0 else tv[int(i[j])]
    base = np.maximum(base, 1e-9)
    g1 = np.log((tv1 + 1) / (base + 1))
    g3 = np.log((tv3 / 3 + 1) / (base + 1))
    g5 = np.log((tv5 / 5 + 1) / (base + 1))
    g15 = np.log((tv15 / 15 + 1) / (base + 1))
    accel = g5 - g15
    # 지속성: 최근 5분 중 tv > 1.5×base 인 분 비율
    win5 = swv(tv, 5)[i - 4]
    persist = (win5 > (1.5 * base)[:, None]).mean(1)
    ret5 = c[i] / np.maximum(c[i - 5], 1e-12) - 1.0
    ret15 = c[i] / np.maximum(c[i - 15], 1e-12) - 1.0
    ret60 = c[i] / np.maximum(c[i - 60], 1e-12) - 1.0
    tpv = g5 / (np.abs(ret5) * 100 + 0.2)
    def stdw(w):
        a = np.maximum(i - w, 0)
        k = np.maximum(i - a, 1)
        m = (p1[i] - p1[a]) / k
        return np.sqrt(np.maximum((p2[i] - p2[a]) / k - m * m, 0.0))
    vc = stdw(15) / np.maximum(stdw(60), 1e-6)
    # 5분 거래대금 z (직전 11개 5분 창 대비)
    idx5 = i[:, None] - 5 * np.arange(0, 12)[None, :]
    tv5m = pv[idx5 + 1] - pv[idx5 - 4]
    b = tv5m[:, 1:]
    z5 = (tv5m[:, 0] - b.mean(1)) / np.maximum(b.std(1), 1e-9)
    if r5_btc is not None:
        pos = np.searchsorted(r5_btc[0], ts[i])
        pos = np.clip(pos, 0, len(r5_btc[0]) - 1)
        zbtc = r5_btc[1][pos]
        relbtc = z5 - zbtc
    else:
        relbtc = np.zeros(len(i))
    Wl = swv(l, 60)[i - 59].min(1)
    Wh = swv(h, 60)[i - 59].max(1)
    dist60 = c[i] / np.maximum(Wh, 1e-12) - 1.0
    rngpos = (c[i] - Wl) / np.maximum(Wh - Wl, 1e-9)
    # 운영 ACCEL 정의의 두 번째 항(prior15)과 ZVOL2.5 정의의 z_vol(내 z5 와 같은 식),
    # 그리고 유동성 필터(연속 패널과 같은 조건)용 tv60·price 를 함께 담는다.
    prior15 = c[i - 5] / np.maximum(c[i - 20], 1e-12) - 1.0
    tv60 = pv[i + 1] - pv[i - 59]
    F = np.stack([ret5, ret15, ret60, g1, g3, g5, g15, accel, persist, tpv, vc, relbtc,
                  dist60, rngpos, prior15, z5, tv60, c[i]], 1).astype(np.float32).astype(np.float64)
    # float32 로 한 번 양자화한 뒤 float64 로 비교한다 — 운영 패널(float32 저장)과 같은 값·같은 경계 판정.
    return dict(ts=ts[i], F=F)


def btc_z5(conn, lo, hi):
    A = SG.read_market(conn, "KRW-BTC", lo - 7200, hi + 7200)
    if A is None:
        return None
    f = feats_A(A, None)
    return (f["ts"], f["F"][:, 0] * 0 + 0) if False else _btc_z(A)


def _btc_z(A):
    tv = A["tv"]
    ts = A["ts"]
    n = len(ts)
    i = np.arange(60, n)
    pv = np.concatenate([[0.0], np.cumsum(tv)])
    idx5 = i[:, None] - 5 * np.arange(0, 12)[None, :]
    tv5m = pv[idx5 + 1] - pv[idx5 - 4]
    b = tv5m[:, 1:]
    z = (tv5m[:, 0] - b.mean(1)) / np.maximum(b.std(1), 1e-9)
    return (ts[i], z.astype(np.float32))


def label_A(A, i, entry=None):
    h, l, c = A["h"], A["l"], A["c"]
    e = c[i] if entry is None else entry
    if i + HOLD >= len(c):
        return None, "no_forward", 0, None
    return SG.label_forward_bars(e, h[i + 1:i + HOLD + 1], l[i + 1:i + HOLD + 1], c[i + HOLD])


def build_A(conn, symbols, window):
    lo, hi = WINDOWS[window]
    lo, hi = ep(lo), ep(hi)
    _b = SG.read_market(conn, "KRW-BTC", lo - 7200, hi + 7200)
    btc = _btc_z(_b) if (_b is not None and len(_b["ts"]) > 130) else None
    parts = []
    for m in symbols:
        A = SG.read_market(conn, m, lo - 7200, hi + 7200)
        if A is None or len(A["ts"]) < 130:
            continue
        # **구간 분리**(운영 패널·평가기와 같은 규칙): 90초 초과 공백에서 끊고 특징을 계산한다.
        #   → 공백을 가로지른 5분·60분 수익이 섞이지 않는다(같은 행·같은 정의).
        for s0, e0 in OE.segments(A["ts"]):
            if e0 - s0 < 61 + HOLD:      # 운영 패널과 같은 기준(전방 60봉 확보 가능한 구간만)
                continue
            seg = {k: A[k][s0:e0] for k in ("ts", "o", "h", "l", "c", "v", "tv")}
            f = feats_A(seg, btc)
            if f is None:
                continue
            ts = f["ts"]
            keep = (ts >= lo) & (ts < hi)
            idx = np.arange(60, len(seg["ts"]))[keep]
            if len(idx) == 0:
                continue
            lab = np.full(len(idx), -1.0)
            net = np.full(len(idx), np.nan)
            for j, k in enumerate(idx):
                lb, _code, _amb, nv = label_A(seg, int(k))
                if lb is not None:
                    lab[j] = lb
                    net[j] = nv
            F = f["F"][keep]
            # 연속(continuous) 모집단과 **같은 행 조건**: 가격 ≥10원, 최근 60분 거래대금 ≥10억,
            # 그리고 전방 60봉이 온전히 존재(패널과 같은 규칙 — 꼬리 행은 만들지 않는다).
            liq = (F[:, 17] >= 10.0) & (F[:, 16] >= 1e9) & (lab >= 0)
            if not liq.any():
                continue
            parts.append(dict(ts=ts[keep][liq], F=F[liq], lab=lab[liq], net=net[liq], sym=m))
    if not parts:
        return None
    return dict(ts=np.concatenate([p["ts"] for p in parts]),
                F=np.concatenate([p["F"] for p in parts]),
                lab=np.concatenate([p["lab"] for p in parts]),
                net=np.concatenate([p["net"] for p in parts]),
                sym=np.concatenate([[p["sym"]] * len(p["ts"]) for p in parts]),
                symbols=sorted({p["sym"] for p in parts}))


# ───────────────────────────────────────────── B: sparse 특징
def build_B(window, symbols):
    """sparse 패널(무거래 포함 전체 1분 격자)에서 특징을 만들어 **체결 분**만 남긴다.

    27차 P0-B: `sparse_grid.db` 의 `pg_panel` 직접 읽기 → 트랙1 통합 리더
    `sparse_shards.open_panel(readonly=True)` 의 `panel_view_all` 로 전환했다.
    """
    sg = SH.open_panel(readonly=True)
    lo, hi = WINDOWS[window]
    lo, hi = ep(lo), ep(hi)
    parts = []
    try:
        for m in symbols:
            if m is None:
                continue
            rows = sg.execute("select minute_ts,coalesce(observed_close,-1),coalesce(minutes_since_last_trade,-1),"
                              "coalesce(turnover_5m,-1),coalesce(turnover_60m,-1),coalesce(x_r5,-9),"
                              "coalesce(x_p15,-9),coalesce(x_zvol,-9),coalesce(lab,-1),"
                              "coalesce(net,-99) from panel_view_all where market=? and \"window\"=?"
                              " and minute_ts>=? and minute_ts<? order by minute_ts",
                              (m, window, lo, hi)).fetchall()
            if not rows:
                continue
            a = np.array(rows, float)
            ts = a[:, 0].astype(np.int64)
            px = a[:, 1]
            n = len(ts)
            traded = px > 0
            # 마지막 체결가 forward fill (벡터)
            fidx = np.where(traded, np.arange(n), -1)
            np.maximum.accumulate(fidx, out=fidx)
            ff = np.where(fidx >= 0, px[np.maximum(fidx, 0)], np.nan)
            gap = a[:, 2]
            gap30 = np.concatenate([np.full(30, np.nan), gap[:-30]])
            gap_shrink = (gap >= 0) & (gap <= 3) & (gap30 >= 10)
            act = traded.astype(float)
            cs = np.concatenate([[0.0], np.cumsum(act)])
            i = np.arange(60, n)
            act15 = cs[i + 1] - cs[np.maximum(i - 14, 0)]
            act45 = cs[np.maximum(i - 14, 0)] - cs[np.maximum(i - 59, 0)]
            act_ratio = act15 / 15.0 - act45 / 45.0
            act30 = cs[i + 1] - cs[np.maximum(i - 29, 0)]
            tv5 = a[:, 3]
            up = np.zeros(n)
            ok = np.isfinite(tv5) & (tv5 >= 0)
            up[1:] = (ok[1:] & ok[:-1] & (tv5[1:] > tv5[:-1])).astype(float)
            upc = np.concatenate([[0.0], np.cumsum(up)])
            persist = upc[i + 1] - upc[np.maximum(i - 4, 0)]
            from numpy.lib.stride_tricks import sliding_window_view as swv
            win = swv(np.where(ok, tv5, 0.0), 60)
            tvg = np.log((np.maximum(tv5[i], 0) + 1) / (np.maximum(np.median(win[i - 59], 1), 0) + 1))
            px15 = np.full(n, np.nan)
            px60 = np.full(n, np.nan)
            with np.errstate(invalid="ignore"):
                px15[15:] = ff[15:] / np.where(ff[:-15] > 0, ff[:-15], np.nan) - 1.0
                px60[60:] = ff[60:] / np.where(ff[:-60] > 0, ff[:-60], np.nan) - 1.0
            keep = (i >= 60) & traded[i] & np.isfinite(px15[i]) & np.isfinite(px60[i])
            if not keep.any():
                continue
            ii = i[keep]
            net = a[ii, 9].copy()
            net[net <= -90] = np.nan          # NULL(net=-99)은 평균에서 제외 — 0/가짜값으로 대체하지 않는다
            F = np.stack([act15[keep], act_ratio[keep], persist[keep], act30[keep],
                          gap_shrink[i][keep].astype(float), tvg[keep],
                          a[ii, 5], a[ii, 6], a[ii, 7], px15[ii], px60[ii]], 1
                         ).astype(np.float32).astype(np.float64)
            parts.append(dict(ts=ts[ii], F=F, lab=a[ii, 8], net=net, sym=m))
    finally:
        sg.close()
    if not parts:
        return None
    return dict(ts=np.concatenate([p["ts"] for p in parts]),
                F=np.concatenate([p["F"] for p in parts]),
                lab=np.concatenate([p["lab"] for p in parts]),
                net=np.concatenate([p["net"] for p in parts]),
                sym=np.concatenate([[p["sym"]] * len(p["ts"]) for p in parts]),
                symbols=sorted({p["sym"] for p in parts}))


# ───────────────────────────────────────────── 평가(@market 10/day)
def evaluate(D, mask, n_days, events=None):
    """@market 10/day + 30분 쿨다운. **검열(censored) 행도 선택에는 참여**한다(평가기와 동일)."""
    idx = np.flatnonzero(mask)
    sel = FH.select_market(D["ts"], D["sym"], PER_DAY, CD, subset=idx)
    if len(sel) == 0:
        return dict(n=0, n_labelled=0, precision=None, mean_net=None, per_day=0.0, days=0,
                    censored=0, captured=None)
    lab = D["lab"][sel]
    known = lab >= 0
    tp = int((lab == 1).sum())
    n_lab = int(known.sum())
    net = D["net"][sel]
    net = net[np.isfinite(net)]
    days = len({(int(t) + 32400) // 86400 for t in D["ts"][sel]})
    out = dict(n=int(len(sel)), n_labelled=n_lab, tp=tp,
               precision=round(float(tp / n_lab), 4) if n_lab else None,
               mean_net=round(float(net.mean()), 3) if len(net) else None,
               per_day=round(len(sel) / max(1, n_days), 2), days=int(days),
               censored=int(len(sel) - n_lab), raw_signals=int(len(idx)),
               selected_ts=D["ts"][sel], selected_sym=D["sym"][sel])
    if events is not None:
        cap = set()
        for s, evs in events.items():
            m = out["selected_sym"] == s
            sig = np.sort(out["selected_ts"][m]) if m.any() else np.array([], np.int64)
            for t in evs:
                if len(sig) and ((sig <= t) & (sig >= t - 3600)).any():
                    cap.add((s, int(t)))
        out["captured"] = len(cap)
        out["captured_set"] = cap
    return out


def events_from(D, mask_days=None):
    """(종목, 사건시각) — lab==1 을 종목별 60분 간격으로 묶은 고유 급등 사건."""
    sel = D["lab"] == 1
    if mask_days is not None:
        sel = sel & mask_days
    out = {}
    for s in np.unique(D["sym"][sel]):
        t = np.sort(D["ts"][sel & (D["sym"] == s)])
        keep, last = [], -10 ** 12
        for x in t:
            if int(x) - last > 3600:
                keep.append(int(x))
                last = int(x)
        out[s] = keep
    return out


def select_market_day(D, mask, text):
    """@market 10/day 준수 확인용: 하루 선택 건수·쿨다운 위반 수."""
    idx = np.flatnonzero(mask & (D["lab"] >= 0))
    sel = FH.select_market(D["ts"], D["sym"], PER_DAY, CD, subset=idx)
    per_day = {}
    last, viol = {}, 0
    for i in np.argsort(D["ts"][sel]):
        j = sel[i]
        d = (int(D["ts"][j]) + 32400) // 86400
        per_day[d] = per_day.get(d, 0) + 1
        s = str(D["sym"][j])
        if s in last and int(D["ts"][j]) - last[s] < CD:
            viol += 1
        last[s] = int(D["ts"][j])
    return dict(max_per_day=max(per_day.values()) if per_day else 0, cooldown_violations=viol,
                days=len(per_day))


def stat_sig(k, n, p0):
    """정확 단측 이항검정(과거 오류 재발 방지: 정규근사 금지)."""
    import math
    if n <= 0 or p0 <= 0 or p0 >= 1:
        return 1.0
    lp = 0.0
    for j in range(k, n + 1):
        lp += (math.lgamma(n + 1) - math.lgamma(j + 1) - math.lgamma(n - j + 1)
               + j * math.log(p0) + (n - j) * math.log1p(-p0))
    return min(1.0, math.exp(lp)) if lp > -700 else 0.0


def rules_A():
    anchors = [("g1", 3, [1.0, 1.5, 2.0]), ("g3", 4, [0.8, 1.2]), ("g5", 5, [0.8, 1.2]),
               ("g15", 6, [0.5, 0.8]), ("accel", 7, [0.3, 0.6]), ("tpv", 9, [1.0, 3.0]),
               ("relbtc", 11, [1.0, 2.0]), ("persist", 8, [0.4, 0.8])]
    ctx = [("vc", 10, "<=", [1.0], "변동성 압축"), ("dist60", 12, "<=", [-0.01], "고점 아래"),
           ("rngpos", 13, ">=", [0.5], "레인지 중간 이상")]
    out = []
    for name, col, thrs in anchors:
        for thr in thrs:
            out.append(dict(name=f"{name}>={thr}", parts=[(col, ">=", thr)]))
            for cname, ccol, cop, cvals, _desc in ctx:
                for cv in cvals:
                    out.append(dict(name=f"{name}>={thr}&{cname}{cop}{cv}",
                                    parts=[(col, ">=", thr), (ccol, cop, cv)]))
    return out


def rules_B():
    return [
        dict(name="gap_shrink", parts=[(4, ">=", 1.0)]),
        dict(name="gap_shrink&act15>=5", parts=[(4, ">=", 1.0), (0, ">=", 5)]),
        dict(name="gap_shrink&persist>=2", parts=[(4, ">=", 1.0), (2, ">=", 2)]),
        dict(name="gap_shrink&act_ratio>=0.1", parts=[(4, ">=", 1.0), (1, ">=", 0.1)]),
        dict(name="act15>=8&persist>=2", parts=[(0, ">=", 8), (2, ">=", 2)]),
        dict(name="act_ratio>=0.2&cumact30>=10", parts=[(1, ">=", 0.2), (3, ">=", 10)]),
        dict(name="tvg>=1.0&act15>=5", parts=[(5, ">=", 1.0), (0, ">=", 5)]),
        dict(name="gap_shrink&persist>=2&act_ratio>=0", parts=[(4, ">=", 1.0), (2, ">=", 2), (1, ">=", 0)]),
    ]


def raw_capture(D, mask, events, window=3600):
    """예산 적용 **전** 원신호가 사건 60분 전~사건 시각에 있었는가(잠재 포착력)."""
    cap = set()
    for s, evs in events.items():
        sel = mask & (D["sym"] == s)
        if not sel.any():
            continue
        t = np.sort(D["ts"][sel])
        for e in evs:
            if len(t) and ((t <= e) & (t >= e - window)).any():
                cap.add((s, int(e)))
    return cap


def mask_from_parts(D, parts, guard_cols, guard):
    m = np.ones(len(D["ts"]), bool)
    for col, op, thr in parts:
        x = D["F"][:, col]
        m &= (x >= thr) if op == ">=" else (x <= thr)
    for col, op, thr in guard:
        x = D["F"][:, guard_cols[col]]
        m &= (x <= thr) if op == "<=" else (x >= thr)
    return m


def accel_mask_A(F):
    """운영 ACCEL 과 같은 식: 5분 +2% 이고 5분 수익 ≥ 2×(직전 15분 수익)."""
    return (F[:, 0] >= 0.02) & (F[:, 0] >= 2 * F[:, 14])


def zvol_mask_A(F):
    """운영 ZVOL2.5 와 같은 식: 거래대금 z ≥ 2.5 이고 5분 수익 ≥ +1%."""
    return (F[:, 15] >= 2.5) & (F[:, 0] >= 0.01)


def run_A(conn, symbols):
    out = dict(universe="A", label="유동성 상위 66종목(continuous)", n_symbols=len(symbols),
               windows=WINDOWS, budget=dict(per_day=PER_DAY, unit="market", cooldown_sec=CD,
                                            tp=TP, sl=SL, hold_min=HOLD, fee_pct=FEE_PCT),
               feature_def=FEAT_DEF_A)
    Ds = {}
    for w in ("dev", "hold"):
        D = build_A(conn, symbols, w)
        Ds[w] = D
        if D is None:
            out[w] = dict(error="no_rows")
            continue
        n_days = {"dev": 10, "hold": 1}[w]
        ev = events_from(D)
        out[w] = dict(rows=int(len(D["ts"])), symbols=len(D["symbols"]),
                      days=int(len({(int(t) + 32400) // 86400 for t in D["ts"]})),
                      base_rate=round(float(D["lab"][D["lab"] >= 0].mean()), 4),
                      events=int(sum(len(v) for v in ev.values())))
        out[w]["events_detail"] = {k: len(v) for k, v in ev.items()} if w == "dev" else None
        # 기존 기준선 (ACCEL: 같은 정의. ZVOL2.5 는 panel 특징에 z_vol 이 없어 별도 계산)
        F = D["F"]
        out[w]["ACCEL"] = _clean(evaluate(D, accel_mask_A(F), n_days, ev))
        out[w]["ZVOL2.5"] = _clean(evaluate(D, zvol_mask_A(F), n_days, ev))
    # ── 발견(dev) 격자 탐색: 게이트(정밀도 기준선 우위 + Bonferroni)
    D = Ds.get("dev")
    if D is None:
        out["result"] = dict(status="no_data")
        return out
    ev_dev = events_from(D)
    n_days = 10
    base_prec = max([v.get("precision") or 0 for k, v in out["dev"].items()
                     if k in ("ACCEL", "ZVOL2.5") and isinstance(v, dict)])
    p0 = float(D["lab"][D["lab"] >= 0].mean())
    guard = [("ret5", "<=", 0.005), ("ret15", "<=", 0.010), ("ret60", "<=", 0.03)]
    guard_cols = dict(ret5=0, ret15=1, ret60=2)
    rows = []
    for r in rules_A():
        m = mask_from_parts(D, r["parts"], guard_cols, guard)
        met = evaluate(D, m, n_days)
        if met["n_labelled"] < 20:
            continue
        pv = stat_sig(met["tp"], met["n_labelled"], max(p0, 1e-9))
        rows.append(dict(rule=r["name"], n=met["n"], n_labelled=met["n_labelled"], tp=met["tp"],
                         precision=met["precision"], mean_net=met["mean_net"], per_day=met["per_day"],
                         lift=round(met["precision"] / p0, 3) if (p0 and met["precision"] is not None) else None,
                         binom_p=round(pv, 6),
                         beats_baseline=bool(met["precision"] is not None and met["precision"] > base_prec + 0.05),
                         raw=met["raw_signals"]))
    rows.sort(key=lambda x: (-(x["lift"] or 0), -x["n"]))
    out["dev"]["grid_tested"] = len(rules_A())
    out["dev"]["top"] = rows[:10]
    # 원신호 기준 포착 진단 — 기존 전략이 놓친 급등을 선행 규칙이 '덮는가'(예산 전)
    m_acc = accel_mask_A(D["F"])
    m_zv = zvol_mask_A(D["F"])
    cap_old = raw_capture(D, m_acc, ev_dev) | raw_capture(D, m_zv, ev_dev)
    all_ev = {(s, int(t)) for s, evs in ev_dev.items() for t in evs}
    diag = dict(events=len(all_ev), captured_by_existing=len(cap_old),
                missed_by_existing=len(all_ev - cap_old), rules=[])
    guard_diag = [("ret5", "<=", 0.005), ("ret15", "<=", 0.010), ("ret60", "<=", 0.03)]
    gcols = dict(ret5=0, ret15=1, ret60=2)
    for r in rows[:5]:
        spec = next(x for x in rules_A() if x["name"] == r["rule"])
        mm = mask_from_parts(D, spec["parts"], gcols, guard_diag)
        cap = raw_capture(D, mm, ev_dev)
        diag["rules"].append(dict(rule=r["rule"], raw_captured=len(cap),
                                  raw_capture_rate=round(len(cap) / len(all_ev), 4) if all_ev else None,
                                  additional_on_missed=len(cap & (all_ev - cap_old))))
    out["dev"]["capture_diagnostics"] = diag
    cand = next((r for r in rows if r["beats_baseline"] and r["binom_p"] < 0.05 / len(rules_A())), None)
    out["discovery"] = dict(base_precision=round(base_prec, 4), p0=round(p0, 4),
                            tested=len(rows), bonferroni_threshold=round(0.05 / len(rules_A()), 8),
                            chosen=cand, note="dev 에서만 임계값 선택")
    if not cand:
        out["result"] = dict(status="no_candidate", valid_candidates=0,
                             reason=("dev 격자에서 기준선(ACCEL/ZVOL2.5) 대비 정밀도 +5%p 이상 & "
                                     "Bonferroni 유의를 동시에 만족하는 규칙이 없다"))
        # 반례·실패 사유는 상위 규칙의 수치가 그대로 근거가 된다.
        return out
    spec = next(r for r in rules_A() if r["name"] == cand["rule"])
    m_dev = mask_from_parts(D, spec["parts"], guard_cols, guard)
    Dh = Ds.get("hold")
    res = dict(rule=cand["rule"], spec=spec["parts"], guard=guard, dev=cand)
    if Dh is not None:
        m_hold = mask_from_parts(Dh, spec["parts"], guard_cols, guard)
        ev_h = events_from(Dh)
        hold = evaluate(Dh, m_hold, 1, ev_h)
        # 기존 전략 대비 추가 포착
        Fh = Dh["F"]
        m_old = ((Fh[:, 0] >= 0.02) & (Fh[:, 0] >= 2 * Fh[:, 1]))
        old = evaluate(Dh, m_old, 1, ev_h)
        missed = {(s, t) for s, evs in ev_h.items() for t in evs} - old.get("captured_set", set())
        add = missed & hold.get("captured_set", set())
        res["hold"] = _clean(hold)
        res["hold"]["base_rate"] = round(float(Dh["lab"][Dh["lab"] >= 0].mean()), 4)
        res["hold"]["lift"] = (round(hold["precision"] / res["hold"]["base_rate"], 3)
                               if hold.get("precision") and res["hold"]["base_rate"] else None)
        res["hold"]["budget_check"] = select_market_day(Dh, m_hold, "hold")
        res["hold"]["additional_capture"] = dict(
            missed_by_existing=len(missed), additional=len(add),
            additional_rate=round(len(add) / len(missed), 4) if missed else None,
            examples=sorted([(s, int(t)) for s, t in list(add)[:5]]))
        res["status"] = ("validated" if (hold.get("n", 0) >= 5 and hold.get("precision") is not None
                                        and hold["precision"] > res["hold"]["base_rate"]) else
                         "not_validated_on_hold")
    out["result"] = dict(valid_candidates=1, **res)
    return out


def run_B(symbols):
    out = dict(universe="B", label="저유동성 236종목(sparse_grid)", n_symbols=len(symbols),
               windows=WINDOWS, budget=dict(per_day=PER_DAY, unit="market", cooldown_sec=CD,
                                            tp=TP, sl=SL, hold_min=HOLD, fee_pct=FEE_PCT),
               feature_def=FEAT_DEF_B)
    Ds = {}
    for w, n_days in (("dev", 10), ("hold", 1)):
        D = build_B(w, symbols)
        Ds[w] = D
        if D is None:
            out[w] = dict(error="no_rows")
            continue
        ev = events_from(D)
        out[w] = dict(rows=int(len(D["ts"])), symbols=len(D["symbols"]),
                      days=int(len({(int(t) + 32400) // 86400 for t in D["ts"]})),
                      base_rate=round(float(D["lab"][D["lab"] >= 0].mean()), 4),
                      events=int(sum(len(v) for v in ev.values())))
        F = D["F"]
        m_accel = (F[:, 6] >= 0.02) & (F[:, 6] >= 2 * F[:, 7])       # x_r5, x_p15
        m_zvol = (F[:, 8] >= 2.5) & (F[:, 6] >= 0.01)                 # x_zvol(v2), x_r5
        out[w]["ACCEL"] = _clean(evaluate(D, m_accel, n_days, ev))
        out[w]["ZVOL2.5"] = _clean(evaluate(D, m_zvol, n_days, ev))
    D = Ds.get("dev")
    if D is None:
        out["result"] = dict(status="no_data")
        return out
    ev_dev = events_from(D)
    p0 = float(D["lab"][D["lab"] >= 0].mean())
    base_prec = max([v.get("precision") or 0 for k, v in out["dev"].items()
                     if k in ("ACCEL", "ZVOL2.5") and isinstance(v, dict)])
    guard = [("px15", "<=", 0.010), ("px60", "<=", 0.03)]
    guard_cols = dict(px15=9, px60=10)
    rows = []
    for r in rules_B():
        m = mask_from_parts(D, r["parts"], guard_cols, guard)
        met = evaluate(D, m, 10)
        if met["n_labelled"] < 20:
            continue
        pv = stat_sig(met["tp"], met["n_labelled"], max(p0, 1e-9))
        rows.append(dict(rule=r["name"], n=met["n"], n_labelled=met["n_labelled"], tp=met["tp"],
                         precision=met["precision"], mean_net=met["mean_net"], per_day=met["per_day"],
                         lift=round(met["precision"] / p0, 3) if (p0 and met["precision"] is not None) else None,
                         binom_p=round(pv, 6),
                         beats_baseline=bool(met["precision"] is not None and met["precision"] > base_prec + 0.05),
                         raw=met["raw_signals"]))
    rows.sort(key=lambda x: (-(x["lift"] or 0), -x["n"]))
    out["dev"]["grid_tested"] = len(rules_B())
    out["dev"]["top"] = rows[:8]
    Fb = D["F"]
    cap_old = (raw_capture(D, (Fb[:, 6] >= 0.02) & (Fb[:, 6] >= 2 * Fb[:, 7]), ev_dev)
               | raw_capture(D, (Fb[:, 8] >= 2.5) & (Fb[:, 6] >= 0.01), ev_dev))
    all_ev = {(s, int(t)) for s, evs in ev_dev.items() for t in evs}
    diag = dict(events=len(all_ev), captured_by_existing=len(cap_old),
                missed_by_existing=len(all_ev - cap_old), rules=[])
    gcols = dict(px15=9, px60=10)
    guard_diag = [("px15", "<=", 0.010), ("px60", "<=", 0.03)]
    for r in rows[:5]:
        spec = next(x for x in rules_B() if x["name"] == r["rule"])
        mm = mask_from_parts(D, spec["parts"], gcols, guard_diag)
        cap = raw_capture(D, mm, ev_dev)
        diag["rules"].append(dict(rule=r["rule"], raw_captured=len(cap),
                                  raw_capture_rate=round(len(cap) / len(all_ev), 4) if all_ev else None,
                                  additional_on_missed=len(cap & (all_ev - cap_old))))
    out["dev"]["capture_diagnostics"] = diag
    cand = next((r for r in rows if r["beats_baseline"] and r["binom_p"] < 0.05 / max(1, len(rules_B()))), None)
    out["discovery"] = dict(base_precision=round(base_prec, 4), p0=round(p0, 4), tested=len(rows),
                            bonferroni_threshold=round(0.05 / max(1, len(rules_B())), 8),
                            chosen=cand, note="dev 에서만 임계값 선택")
    if not cand:
        out["result"] = dict(status="no_candidate", valid_candidates=0,
                             reason="dev 에서 기준선 대비 정밀도 우위 + Bonferroni 유의를 만족하는 재활성화 규칙 없음")
        return out
    spec = next(r for r in rules_B() if r["name"] == cand["rule"])
    res = dict(rule=cand["rule"], spec=spec["parts"], guard=guard, dev=cand)
    Dh = Ds.get("hold")
    if Dh is not None:
        m_hold = mask_from_parts(Dh, spec["parts"], guard_cols, guard)
        ev_h = events_from(Dh)
        hold = evaluate(Dh, m_hold, 1, ev_h)
        Fh = Dh["F"]
        old = evaluate(Dh, (Fh[:, 6] >= 0.02) & (Fh[:, 6] >= 2 * Fh[:, 7]), 1, ev_h)
        missed = {(s, t) for s, evs in ev_h.items() for t in evs} - old.get("captured_set", set())
        add = missed & hold.get("captured_set", set())
        res["hold"] = _clean(hold)
        res["hold"]["base_rate"] = round(float(Dh["lab"][Dh["lab"] >= 0].mean()), 4)
        res["hold"]["budget_check"] = select_market_day(Dh, m_hold, "hold")
        res["hold"]["additional_capture"] = dict(
            missed_by_existing=len(missed), additional=len(add),
            additional_rate=round(len(add) / len(missed), 4) if missed else None,
            examples=sorted([(s, int(t)) for s, t in list(add)[:5]]))
        res["status"] = ("validated" if (hold.get("n", 0) >= 5 and hold.get("precision") is not None
                                        and hold["precision"] > res["hold"]["base_rate"]) else
                         "not_validated_on_hold")
    out["result"] = dict(valid_candidates=1, **res)
    return out


def _clean(met):
    if met is None:
        return None
    d = {k: v for k, v in met.items() if k not in ("selected_ts", "selected_sym", "captured_set")}
    return d


def parity_check(conn, symbols):
    """내 평가기가 common_ledger.evaluate 와 같은 ACCEL 수치를 내는지(같은 데이터·같은 예산)."""
    try:
        lo, hi = WINDOWS["dev"]
        data, _ = CL.load("continuous", "dev", only=set(symbols))
        blk = CL.evaluate(data, "ACCEL", 10, len(symbols), *CL.events(data), budget_unit="market")
        D = build_A(conn, symbols, "dev")
        F = D["F"]
        mine = evaluate(D, accel_mask_A(F), 10)
        return dict(reference=dict(n=blk["signals_selected"], tp=blk["tp"],
                                   precision=blk["precision"]["value"]),
                    mine=dict(n=mine["n"], tp=mine["tp"], precision=mine["precision"]),
                    match=bool(blk["signals_selected"] == mine["n"] and blk["tp"] == mine["tp"]))
    except Exception as e:
        return dict(error=f"{type(e).__name__}: {e}")


def main(argv=None):
    ap = argparse.ArgumentParser(description="거래대금 선행 가속 최초 실험")
    ap.add_argument("--universe", default="AB", choices=["A", "B", "AB"])
    ap.add_argument("--out", default=str(OUT_JSON))
    a = ap.parse_args(argv)
    t0 = time.time()
    conn = sqlite3.connect(f"file:{OP_DB}?mode=ro", uri=True, timeout=30)
    A = load_A_symbols()
    B = load_B_symbols()
    doc = dict(engine=ENGINE_VERSION, grid_version=GRID_VERSION, feat_version=FEAT_VERSION,
               generated_at=_dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
               universe_split=dict(A_continuous=len(A), B_low_liquidity=len(B),
                                   total=len(A) + len(B), disjoint=len(set(A) & set(B)) == 0),
               protocol="budget-proto-v2-20261120 (@market 10/day + 종목 30분 쿨다운)",
               note=("A·B 각각 따로 발견·검증했다. 한 유니버스의 임계값을 다른 쪽에 적용하지 않았다. "
                     "유효 후보 0개는 0개로 기록한다."))
    doc["parity_check_ACCEL"] = parity_check(conn, A)
    if "A" in a.universe:
        doc["A"] = run_A(conn, A)
    if "B" in a.universe:
        doc["B"] = run_B(B)
    conn.close()
    doc["sec"] = round(time.time() - t0, 1)
    Path(a.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str))
    brief = {u: (doc.get(u, {}).get("result") or {}) for u in ("A", "B") if u in doc}
    print(json.dumps(dict(sec=doc["sec"], out=a.out,
                          result={u: dict(status=v.get("status"),
                                          valid_candidates=v.get("valid_candidates"),
                                          rule=v.get("rule")) for u, v in brief.items()}),
                     ensure_ascii=False, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
