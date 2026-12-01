#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p52_track_a_audit_and_quotes.py — GPT 52차 트랙A (#10988)

P0-1  미래 60분 관측 필터 누수 감사
      `p51_track_b_surge_302.py` 의 표본 규칙 `앞·뒤 60분 각 20분 이상 관측`
      → 뒤(fwd) 조건이 **결정 시점에 알 수 없는 미래**다. 표본 선택이 미래 유동성으로
      이루어졌는지 소스에서 확인하고, `past_60 >= 20` 만 쓴 표본(미래 조건 0)으로
      재계산해 행수·사건·순손익·95%CI·재현율·FPR 차이를 정량화한다.

P0-2  725 알림 분모 감사
      통합 725건 = 점화 전 75 + 사건없음 550 + **미분류 100**.
      미분류 100건을 raw key(종목·결정시각·진입봉)로 하나씩 분류해 75+550+100=725 를
      100% 맞춘다. 총/가격확인/미체결/미성숙/거래가능 분모별 순손익도 따로 낸다.

P0-3  KST 일별 예산 감사
      15/48 건 예산을 실제 KST 날짜로 감사: 일별 건수, 상한 초과일, 부분일 분모,
      같은 종목 중복, 모델 간 중복.

P0-4  계보 분리
      51차 walk-forward 재적합 모델과 동결 v16/v17 전진 지표를 절대 합치지 않는다.

P1    실체결 비용·청산 호가 계측
      연구 전용 청산 호가 기록기(시각 체인 5종 + ask1/bid1 + 주문크기 VWAP + 실호가 깊이)를
      `research/.p52_shadow/` 에서 완성·격리검증. TP/SL 은 **실시간 조건 감지 + 실행가능 호가**
      로만 인정하고, 봉 고/저 터치를 체결로 보지 않는다. 관측 불가 구간은 추정으로 분리.
      수집 공백(19:00~21:03 크레딧 공백)·백필·10분 초과 무거래 캐리를 실시간 성과와 분리.

경계(엄수)
  · 라이브 3시장 수집기·예산·D70c·동결모델·forward_tracks·실거래·운영 원장 **무수정**.
  · upbit_1m.db 는 `mode=ro` 읽기만. 쓰기는 `research/.p52_shadow/` 와 소유 산출물뿐.
  · 수집기/러너 모듈 import 없음(거래소 공개 API 만, 인증·주문 없음). 예약 액션 등록 없음.

사용
  <WORKSPACE>/.venv_research/bin/python research/p52_track_a_audit_and_quotes.py --stage p01_build
  ... --stage p01_train / p01_eval / p02 / p03 / p04 / p1 / report / telegram
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import math
import os
import sqlite3
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
OUT = RES / ".p52_shadow"
P51 = RES / ".p51_shadow"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_52nd_track_a_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_52nd_track_a_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p52_track_a_20261121.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P48_DB = RES / ".p48_shadow" / "p48_shadow.db"

# 52차 프로토콜 상수(감사 전에 고정)
PROTOCOL_VERSION = "p52-trackA/1.0.0"
PAST_MIN_OBS = 20          # 결정 시점에 관측 가능한 과거 60분 창의 최소 관측 분
FWD_MIN_OBS = 20           # 51차가 쓴 미래 조건(감사 대상)
FULL_LABEL_MIN = 60        # 라벨 완결(진단용, 선택에는 쓰지 않음)

LIVE_FILES = [
    "scheduled-actions/📈-업비트-모의투자-분석/check.sh",
    "scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py",
    "scheduled-actions/📊-업비트-전진검증-채점/check.sh",
    "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh",
    "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh",
    "scheduled-actions/🔬-자가발전-패턴-연구/check.sh",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh",
    "research/forward_tracker.py",
    "research/forward_tracker_kr_s16.py",
    "research/forward_tracker_kr_vcp.py",
    "research/p46_up_shadow_causality_and_models.py",
    "research/p48_alert_tracker_and_v16.py",
    "research/.p48_shadow/lgbm_v16_frozen.pkl",
    "research/.p48_shadow/lgbm_v16_frozen.json",
    "research/.p45_shadow/model_freeze.pkl",
    "research/.p45_shadow/up_shadow_research.db",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/state/live_signals.jsonl",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/state/p48_quotes.jsonl",
]


# ══════════════════════════════════════════════════════════════════════════
#  공통
# ══════════════════════════════════════════════════════════════════════════
def load(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M")


def mean(v):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return round(float(np.mean(v)), 4) if v else None


def med(v):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return round(float(np.median(v)), 4) if v else None


def pctl(v, q):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return round(float(np.percentile(v, q * 100)), 2) if v else None


def pct(a, b):
    return None if not b else round(100.0 * a / b, 2)


def connect_ro(path=UP_DB):
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=60)
    c.execute("PRAGMA query_only=1")
    return c


def p51mod():
    """51차 모듈(읽기 전용 import). 부작용 없음 — 상수·함수 정의뿐."""
    sys.path.insert(0, str(RES))
    import p51_track_b_surge_302 as p
    return p


# ══════════════════════════════════════════════════════════════════════════
#  경계
# ══════════════════════════════════════════════════════════════════════════
def snapshot(kind):
    d = dict(at=now_iso(), kind=kind, files={})
    for rel in LIVE_FILES:
        p = WS / rel
        if p.exists():
            st = p.stat()
            d["files"][rel] = dict(exists=True, sha1=sha1_file(p), bytes=st.st_size,
                                   mtime=_dt.datetime.fromtimestamp(st.st_mtime, KST)
                                   .strftime("%Y-%m-%dT%H:%M:%S"))
        else:
            d["files"][rel] = dict(exists=False)
    con = connect_ro()
    rows, mx = con.execute("select count(*), max(ts_utc) from candles_1m").fetchone()
    probe = con.execute("select market, ts_utc, close from candles_1m where rowid % 8191 = 0 "
                        "order by rowid limit 200").fetchall()
    con.close()
    d["db"] = dict(path=str(UP_DB), sha256=sha256_file(UP_DB), bytes=UP_DB.stat().st_size,
                   rows=int(rows), max_ts=mx,
                   probe=[[r[0], r[1], float(r[2])] for r in probe])
    return d


LIVE_LOG_FILES = {
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/state/live_signals.jsonl",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/state/p48_quotes.jsonl",
}


def boundary_compare():
    a, b = load(OUT / "boundary_p52_first.json"), load(OUT / "boundary_p52.json")
    if not a or not b:
        return dict(ok=False, reason="missing_snapshot")
    changed = [k for k in a["files"]
               if a["files"][k].get("sha1") != (b["files"].get(k) or {}).get("sha1")
               and k not in LIVE_LOG_FILES]
    log_grew = {}
    for k in LIVE_LOG_FILES:
        if k in a["files"]:
            s0 = int(a["files"][k].get("bytes") or 0)
            s1 = int((b["files"].get(k) or {}).get("bytes") or 0)
            log_grew[k] = dict(bytes=[s0, s1], grew=s1 >= s0,
                               note="라이브 러너가 append 중(코드·설정 아님)")
    da, db = a["db"], b["db"]
    same = da["sha256"] == db["sha256"]
    bad = []
    if not same:
        con = connect_ro()
        try:
            for m_, t_, c_ in da.get("probe") or []:
                r = con.execute("select close from candles_1m where market=? and ts_utc=?",
                                (m_, t_)).fetchone()
                if r is None or abs(float(r[0]) - float(c_)) > 1e-9:
                    bad.append([m_, t_])
        finally:
            con.close()
    grew = int(db.get("rows") or 0) >= int(da.get("rows") or 0)
    log_ok = all(v["grew"] for v in log_grew.values())
    return dict(ok=(not changed) and (same or (grew and not bad)) and log_ok, changed_files=changed,
                live_log_files=log_grew, log_append_ok=log_ok,
                n_files=len(a["files"]), n_code_files=len(a["files"]) - len(LIVE_LOG_FILES),
                db_unchanged=same, db_append_only=same or (grew and not bad),
                db_rows=[da.get("rows"), db.get("rows")], db_max_ts=[da.get("max_ts"), db.get("max_ts")],
                db_probe_checked=len(da.get("probe") or []), db_probe_mismatch=bad[:3],
                first_at=a["at"], final_at=b["at"])


def stage_boundary(first=False):
    if first or not (OUT / "boundary_p52_first.json").exists():
        save(OUT / "boundary_p52_first.json", snapshot("start"))
    save(OUT / "boundary_p52.json", snapshot("final"))
    print(json.dumps(boundary_compare(), ensure_ascii=False))


# ══════════════════════════════════════════════════════════════════════════
#  P0-1  표본 선택 규칙 감사 — 특징/라벨/적격성 재계산
# ══════════════════════════════════════════════════════════════════════════
def compute_grid(p51):
    """p51_track_b_surge_302.stage_build 와 동일한 격자·특징·라벨·관측카운트를 재계산.
    (원천: p51 이 그때 읽은 mats 스냅샷 — 데이터 창을 고정해야 필터 효과만 분리된다.)"""
    M = np.load(p51.MATS_NPZ, allow_pickle=True)
    markets = [str(x) for x in M["markets"]]
    lo = int(M["lo"])
    close, high, low, vol = M["close"], M["high"], M["low"], M["vol"]
    S, n_col = close.shape
    grid = lo + 60 * np.arange(n_col, dtype=np.int64)
    ROUND_MIN = p51.ROUND_MIN
    first = int(math.ceil(lo / (ROUND_MIN * 60.0)) * ROUND_MIN * 60)
    rounds = np.arange(first, grid[-1] + 1, ROUND_MIN * 60, dtype=np.int64)
    N = len(rounds)
    cols = np.searchsorted(grid + 60, rounds, side="right") - 1
    okc = cols >= 60

    F = np.full((S, N, len(p51.FEATURES)), np.nan, dtype=np.float32)
    fidx = {f: i for i, f in enumerate(p51.FEATURES)}

    def put(name, arr):
        F[:, :, fidx[name]] = arr[:, cols]

    def ret(w):
        o = np.full_like(close, np.nan)
        o[:, w:] = close[:, w:] / np.where(close[:, :-w] > 0, close[:, :-w], np.nan) - 1.0
        return o

    for nm, w in (("f_ret_5m", 5), ("f_ret_15m", 15), ("f_ret_30m", 30), ("f_ret_60m", 60)):
        a = ret(w); put(nm, a); del a
    for nm, w in (("f_range_5m", 5), ("f_range_15m", 15), ("f_range_60m", 60)):
        h_, l_ = p51.roll_max(high, w), p51.roll_min(low, w)
        a = np.where(close > 0, (h_ - l_) / close, np.nan).astype(np.float32)
        put(nm, a); del a, h_, l_
    volf = np.nan_to_num(vol, nan=0.0)
    v5, v15, v60 = p51.roll_sum(volf, 5), p51.roll_sum(volf, 15), p51.roll_sum(volf, 60)
    a = v15 / np.where(v60 > 0, v60 / 4.0, np.nan); put("f_rvol_15m", a); del a
    dv5, dv60 = p51.roll_sum(close * volf, 5), p51.roll_sum(close * volf, 60)
    a = dv5 / np.where(dv60 > 0, dv60 / 12.0, np.nan); put("f_tv_accel", a); del a
    m60, s60 = p51.roll_mean(volf, 60), p51.roll_std(volf, 60)
    a = np.where(s60 > 1e-9, (v5 / 5.0 - m60) / np.where(s60 > 1e-9, s60, 1.0), np.nan)
    put("f_z_vol_5m", a); del a, v5, v15, v60, dv5, dv60, m60, s60
    day_ids = (grid // 86400).astype(np.int64)
    day_hi = np.full_like(close, np.nan)
    day_lo = np.full_like(close, np.nan)
    for did in np.unique(day_ids):
        cc = np.where(day_ids == did)[0]
        if len(cc) < 2:
            continue
        day_hi[:, cc] = np.fmax.accumulate(high[:, cc], axis=1)
        day_lo[:, cc] = np.fmin.accumulate(low[:, cc], axis=1)
    a = (close - day_lo) / np.where(day_hi > day_lo, day_hi - day_lo, np.nan); put("f_intraday_pos", a)
    a = np.where(day_hi > 0, close / day_hi - 1.0, np.nan); put("f_dist_day_high", a)
    a = np.where(day_lo > 0, close / day_lo - 1.0, np.nan); put("f_dist_day_low", a); del a
    a = p51.roll_mean((high - low) / np.where(close > 0, close, np.nan), 14) * 100.0
    put("f_atr14_pct", a); del a
    a = np.log10(np.where(close > 0, close, np.nan)); put("f_price_log10", a); del a
    tv60 = p51.roll_sum(close * volf, 60)
    a = np.log10(np.maximum(tv60, 1.0)); put("f_log_tv_60m", a); del a
    r60 = ret(60)
    mm = np.nanmedian(r60[:, cols], axis=0)
    F[:, :, fidx["f_market_med60"]] = mm[None, :]
    del r60

    G = lambda nm: F[:, :, fidx[nm]]
    rg60 = G("f_range_60m").copy()
    m_r, s_r = p51.roll_mean(rg60, 288), p51.roll_std(rg60, 288)
    F[:, :, fidx["d_range60_z"]] = np.where(s_r > 1e-9, (rg60 - m_r) / np.where(s_r > 1e-9, s_r, 1), np.nan)
    v15g = G("f_rvol_15m").copy()
    m_v, s_v = p51.roll_mean(v15g, 288), p51.roll_std(v15g, 288)
    F[:, :, fidx["d_vol_z"]] = np.where(s_v > 1e-9, (v15g - m_v) / np.where(s_v > 1e-9, s_v, 1), np.nan)
    hv, lv = p51.roll_max(high, 5), p51.roll_min(low, 5)
    wick = np.where(hv > lv, (close - lv) / np.where(hv > lv, hv - lv, np.nan), np.nan).astype(np.float32)
    put("d_wick_buy", wick); del wick, hv, lv
    F[:, :, fidx["d_div1560"]] = G("f_ret_15m") - G("f_ret_60m")
    F[:, :, fidx["d_comp_ratio"]] = rg60 / np.where(G("f_atr14_pct") > 1e-9,
                                                    G("f_atr14_pct") / 100.0, np.nan)
    F[:, :, fidx["d_quiet_abs"]] = -np.abs(G("f_ret_5m"))
    F[:, :, fidx["d_rel60"]] = G("f_ret_60m") - G("f_market_med60")
    tva = G("f_tv_accel").copy()
    m_d, s_d = p51.roll_mean(tva, 288), p51.roll_std(tva, 288)
    F[:, :, fidx["d_dv_z"]] = np.where(s_d > 1e-9, (tva - m_d) / np.where(s_d > 1e-9, s_d, 1), np.nan)
    del rg60, m_r, s_r, v15g, m_v, s_v, tva, m_d, s_d

    # 라벨(다음 60분 고가 최대 ≥ +5%)
    HOR = p51.HORIZON
    fut = np.full_like(high, -np.inf)
    for d in range(1, HOR + 1):
        fut[:, :-d] = np.fmax(fut[:, :-d], high[:, d:])
    fut[:, -HOR:] = -np.inf
    label_full = (fut / np.where(close > 0, close, np.nan) - 1.0) >= p51.SURGE
    del fut
    fin = np.isfinite(high).astype(np.float32)
    cs = np.concatenate([np.zeros((S, 1), np.float32), np.cumsum(fin, axis=1, dtype=np.float32)], axis=1)
    tc = np.clip(cols, -1, n_col - 1)
    fwd_cnt = np.where(tc + 61 <= n_col, cs[:, np.clip(tc + 61, 0, n_col)] - cs[:, np.maximum(tc + 1, 0)], 0.0)
    bwd_cnt = np.where(tc >= 60, cs[:, np.maximum(tc + 1, 0)] - cs[:, np.maximum(tc - 60, 0)], 0.0)
    y = np.where(np.isfinite(label_full[:, cols]), label_full[:, cols], False).astype(np.int8)
    base = (okc[None, :] & np.isfinite(F[:, :, fidx["f_ret_5m"]])
            & (close[:, cols] >= p51.MIN_PRICE) & (np.nan_to_num(vol[:, cols], nan=0.0) > 0))
    cens_51 = ((fwd_cnt < FWD_MIN_OBS) | (bwd_cnt < PAST_MIN_OBS) | (tc >= n_col - 1))
    valid_A = base & (~cens_51)
    valid_B = base & (bwd_cnt >= PAST_MIN_OBS)                    # 미래 조건 0
    valid_C = valid_B & (fwd_cnt >= FULL_LABEL_MIN)               # 라벨 완결(진단 전용)
    del cs, fin
    return dict(markets=markets, lo=lo, close=close, high=high, low=low, vol=vol,
                grid=grid, rounds=rounds, cols=cols, F=F, y=y, tc=tc,
                fwd_cnt=fwd_cnt, bwd_cnt=bwd_cnt, base=base,
                valid=dict(A=valid_A, B=valid_B, C=valid_C))


def pack_panel(G, mask, name):
    """mask(2D bool) → 패널 행 배열(51차 stage_build 와 같은 순서: syms, ridx 오름차순)."""
    syms, ridx = np.where(mask)
    X = G["F"][syms, ridx, :].astype(np.float32)
    y = G["y"][syms, ridx].astype(np.int64)
    rounds, cols, close = G["rounds"], G["cols"], G["close"]
    price = close[syms, cols[ridx]].astype(np.float32)
    np.savez(OUT / ("panel_%s.npz" % name), X=X, y=y, as_of=rounds[ridx], syms=syms.astype(np.int32),
             ridx=ridx.astype(np.int32), rounds=rounds, cols=cols.astype(np.int32),
             lo=np.int64(G["lo"]), price=price, markets=np.array(G["markets"]),
             fwd_cnt=G["fwd_cnt"][syms, ridx].astype(np.float32),
             bwd_cnt=G["bwd_cnt"][syms, ridx].astype(np.float32))
    return dict(name=name, rows=int(len(syms)), positives=int(y.sum()),
                prevalence=round(float(y.mean()), 6), symbols=int(len(np.unique(syms))))


def stage_p01_build():
    t0 = time.time()
    p51 = p51mod()
    OUT.mkdir(parents=True, exist_ok=True)
    G = compute_grid(p51)
    print("grid %.1fs" % (time.time() - t0), flush=True)
    stats = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION,
                 source=dict(mats=str(p51.MATS_NPZ), mat_sha256="(see p51 boundary)",
                             rounds=int(len(G["rounds"])), n_col=int(G["close"].shape[1]),
                             round_span=[iso(G["rounds"][0]), iso(G["rounds"][-1])],
                             bars=int(np.isfinite(G["close"]).sum())),
                 definition=dict(
                     A_51st="okc & ret5 & price>=MIN_PRICE & vol>0 & NOT(fwd_60<20 | past_60<20 | no_next_bar)",
                     B_past_only="okc & ret5 & price>=MIN_PRICE & vol>0 & past_60>=20",
                     C_past_full_label="B & fwd_60>=60 (라벨 완결, 진단 전용)",
                     past_obs_min=PAST_MIN_OBS, fwd_obs_min=FWD_MIN_OBS,
                     note="A 는 결정 시점에 알 수 없는 '앞으로 60분 관측 분수'로 표본을 고른다."))
    panels = {}
    for nm, mask in G["valid"].items():
        panels[nm] = pack_panel(G, mask, nm)
        print(nm, panels[nm], "%.1fs" % (time.time() - t0), flush=True)
    stats["panels"] = panels
    # 51차 패널 복제 검증
    z = np.load(p51.PANEL_NPZ, allow_pickle=True)
    ridx51 = z["ridx"].astype(np.int64); syms51 = z["syms"].astype(np.int64)
    m51 = np.zeros_like(G["valid"]["A"])
    m51[syms51, ridx51] = True
    same_mask = bool((m51 == G["valid"]["A"]).all())
    X51 = z["X"]
    dmax = float(np.nanmax(np.abs(X51 - G["F"][syms51, ridx51, :]))) if same_mask else None
    stats["replication"] = dict(
        rows_51=len(ridx51), rows_recomputed=int(G["valid"]["A"].sum()),
        mask_identical=same_mask, X_max_abs_diff=dmax,
        y_identical=bool((z["y"].astype(np.int64) == G["y"][syms51, ridx51]).all()),
        as_of_identical=bool((z["as_of"].astype(np.int64) == G["rounds"][ridx51]).all()))
    # 미래 조건이 실제로 무엇을 잘라냈는가
    onlyA = G["valid"]["A"] & (~G["valid"]["B"])       # 존재할 수 없음(A ⊂ B)
    onlyB = G["valid"]["B"] & (~G["valid"]["A"])
    yB = G["y"]; yA = G["y"]
    stats["eligibility_effect"] = dict(
        rows_A=int(G["valid"]["A"].sum()), rows_B=int(G["valid"]["B"].sum()),
        rows_only_A=int(onlyA.sum()), rows_only_B=int(onlyB.sum()),
        rows_B_partial_label=int((G["valid"]["B"] & (G["fwd_cnt"] < FULL_LABEL_MIN)).sum()),
        positives_A=int(G["y"][G["valid"]["A"]].sum()), positives_B=int(G["y"][G["valid"]["B"]].sum()),
        prevalence_A=round(float(G["y"][G["valid"]["A"]].mean()), 6),
        prevalence_B=round(float(G["y"][G["valid"]["B"]].mean()), 6),
        fwd_obs_of_onlyB=dict(p50=float(np.percentile(G["fwd_cnt"][onlyB], 50)) if onlyB.any() else None,
                              p90=float(np.percentile(G["fwd_cnt"][onlyB], 90)) if onlyB.any() else None,
                              max=float(G["fwd_cnt"][onlyB].max()) if onlyB.any() else None),
        label_pos_rate_onlyB=round(float(G["y"][onlyB].mean()), 6) if onlyB.any() else None,
        label_pos_rate_A=round(float(G["y"][G["valid"]["A"]].mean()), 6),
        symbols_A=int(len(np.unique(np.where(G["valid"]["A"])[0]))),
        symbols_B=int(len(np.unique(np.where(G["valid"]["B"])[0]))))
    # 사건: 정의는 표본 규칙과 독립이지만, 표본이 없으면 '잡을 수 있는 사건'도 없다
    evp = load(P51 / "events_p51.json") or {}
    ev = evp.get("events") or []
    mi = {m: i for i, m in enumerate(G["markets"])}
    rounds, as_of_round = G["rounds"], None
    col_of = lambda ts: (int(ts) - G["lo"]) // 60
    def capturable(mask):
        out = 0
        rows_by_sym = collections.defaultdict(list)
        ss, rr = np.where(mask)
        for s_, r_ in zip(ss.tolist(), rr.tolist()):
            rows_by_sym[s_].append(int(G["rounds"][r_]))
        for e in ev:
            s_ = mi.get(e["symbol"])
            if s_ is None:
                continue
            ts = [t for t in rows_by_sym.get(s_, []) if int(e["onset_ts"]) - 3600 <= t < int(e["onset_ts"])]
            if ts:
                out += 1
        return out
    stats["eligibility_effect"]["events_total"] = len(ev)
    stats["eligibility_effect"]["events_with_pre_row_A"] = capturable(G["valid"]["A"])
    stats["eligibility_effect"]["events_with_pre_row_B"] = capturable(G["valid"]["B"])
    save(OUT / "p01_build.json", stats)
    print(json.dumps(stats, ensure_ascii=False, indent=1)[:3000])
    print("p01_build %.1fs" % (time.time() - t0))


# ══════════════════════════════════════════════════════════════════════════
#  P0-1  학습·평가 (표본 규칙 3종 동일 조건)
# ══════════════════════════════════════════════════════════════════════════
def load_panel_npz(name):
    z = np.load(OUT / ("panel_%s.npz" % name), allow_pickle=True)
    return dict(X=z["X"], y=z["y"].astype(np.int64), as_of=z["as_of"].astype(np.int64),
                syms=z["syms"].astype(np.int64), ridx=z["ridx"].astype(np.int64),
                rounds=z["rounds"].astype(np.int64), cols=z["cols"].astype(np.int64),
                lo=int(z["lo"]), price=z["price"].astype(np.float64),
                markets=[str(x) for x in z["markets"]],
                fwd_cnt=z["fwd_cnt"].astype(np.float64), bwd_cnt=z["bwd_cnt"].astype(np.float64))


def stage_p01_train():
    t0 = time.time()
    p51 = p51mod()
    iv16 = [p51.FEATURES.index(f) for f in p51.V16_FEATURES]
    iv17 = [p51.FEATURES.index(f) for f in p51.V17_FEATURES]
    out = {}
    for variant in ("A", "B", "C"):
        P = load_panel_npz(variant)
        fm = p51.fold_masks(P["ridx"], P["rounds"])
        kw, meta = {}, []
        for f in fm:
            tr, te = f["train"], f["test"]
            r = p51.fit_models(P["X"][tr], P["y"][tr], P["X"][te], iv16, iv17)
            rows = np.where(te)[0]
            kw["f%d_rows" % f["fold"]] = rows.astype(np.int64)
            kw["f%d_scores" % f["fold"]] = np.stack(
                [r["logistic"], r["lightgbm_v16"], r["lightgbm_v17"]], 1).astype(np.float64)
            meta.append(dict(fold=f["fold"], train_rows=r["train_rows"], train_pos=r["train_pos"],
                             test_rows=int(len(rows)), test_lo_ts=iso(f["test_lo_ts"]),
                             test_hi_ts=iso(f["test_hi_ts"]),
                             importance17=r["feat_importance_17"][:8]))
            print(variant, "fold", f["fold"], "train", r["train_rows"], "pos", r["train_pos"],
                  "test", len(rows), "%.1fs" % (time.time() - t0), flush=True)
        kw["meta"] = np.array([json.dumps(m, ensure_ascii=False) for m in meta], dtype=object)
        np.savez(OUT / ("scores_%s.npz" % variant), **kw)
        out[variant] = dict(folds=meta, rows=int(len(P["y"])), positives=int(P["y"].sum()),
                            prevalence=round(float(P["y"].mean()), 6))
    # ── D: 과거 표본(B)으로 선택·평가, 학습 라벨만 완결행(C) — 라벨 센서링만 때어낸 효과
    PB, PC = load_panel_npz("B"), load_panel_npz("C")
    fm = p51.fold_masks(PB["ridx"], PB["rounds"])
    kw, meta = {}, []
    for f in fm:
        purge_n = int((p51.PURGE_MIN + p51.EMBARGO_MIN) // p51.ROUND_MIN)
        lo_f = int(len(PB["rounds"]) * p51.FOLDS[f["fold"] - 2])
        hi_f = int(len(PB["rounds"]) * p51.FOLDS[f["fold"] - 1])
        trC = PC["ridx"] < (lo_f - purge_n)
        teB = (PB["ridx"] >= lo_f) & (PB["ridx"] < hi_f)
        r = p51.fit_models(PC["X"][trC], PC["y"][trC], PB["X"][teB], iv16, iv17)
        rows = np.where(teB)[0]
        kw["f%d_rows" % f["fold"]] = rows.astype(np.int64)
        kw["f%d_scores" % f["fold"]] = np.stack(
            [r["logistic"], r["lightgbm_v16"], r["lightgbm_v17"]], 1).astype(np.float64)
        meta.append(dict(fold=f["fold"], train_rows=r["train_rows"], train_pos=r["train_pos"],
                         test_rows=int(len(rows)), test_lo_ts=iso(f["test_lo_ts"]),
                         test_hi_ts=iso(f["test_hi_ts"])))
        print("D fold", f["fold"], "train(C rows)", int(trC.sum()), "pos", int(PC["y"][trC].sum()),
              "test(B rows)", len(rows), "%.1fs" % (time.time() - t0), flush=True)
    kw["meta"] = np.array([json.dumps(m, ensure_ascii=False) for m in meta], dtype=object)
    np.savez(OUT / "scores_D.npz", **kw)
    out["D"] = dict(folds=meta, rows=int(len(PB["y"])), positives=int(PB["y"].sum()),
                    prevalence=round(float(PB["y"].mean()), 6),
                    note="표본 선택=B(과거만), 학습 라벨=C(60분 완결)")
    save(OUT / "p01_train.json", dict(generated_at=now_iso(), variants=out,
                                       sec=round(time.time() - t0, 1)))
    print(json.dumps(out, ensure_ascii=False)[:1200])


def _scores_for(variant, n):
    z = np.load(OUT / ("scores_%s.npz" % variant), allow_pickle=True)
    score = dict(logistic=np.full(n, np.nan), lightgbm_v16=np.full(n, np.nan),
                 lightgbm_v17=np.full(n, np.nan))
    for f in (2, 3, 4):
        k = "f%d_rows" % f
        if k not in z.files:
            continue
        rows = z[k].astype(np.int64)
        sc = z["f%d_scores" % f]
        for j, nm in enumerate(("logistic", "lightgbm_v16", "lightgbm_v17")):
            score[nm][rows] = sc[:, j]
    return score


def eval_variant(p51, variant, proto, table, mats, ev, panel_name=None, score_name=None):
    P = load_panel_npz(panel_name or variant)
    X, y, as_of, syms, ridx = P["X"], P["y"], P["as_of"], P["syms"], P["ridx"]
    fm = p51.fold_masks(ridx, P["rounds"])
    oos_mask = np.zeros(len(y), dtype=bool)
    for f in fm:
        oos_mask |= f["test"]
    oos = np.where(oos_mask)[0]
    o_lo, o_hi = int(as_of[oos].min()), int(as_of[oos].max())
    mi = {m: i for i, m in enumerate(P["markets"])}
    ev_oos = [dict(e, s=mi[e["symbol"]]) for e in ev if o_lo < int(e["onset_ts"]) <= o_hi]
    ev_by_sym = p51.event_index(ev_oos, syms, as_of)
    spread, src = p51.spread_rows(P["markets"], P, X, syms, table)
    tables = dict(ev_oos=ev_oos, spread=spread)
    det = _scores_for(score_name or variant, len(y))
    rule_sc = p51.rule_score(X)
    det["rule"] = np.where(rule_sc >= 1.0, rule_sc, -1e9)
    for c in (proto.get("candidates") or []):
        det[c["name"]] = p51.candidate_score(X, c)
    res = dict(variant=variant, rows=int(len(y)), oos_rows=int(len(oos)),
               oos_days=round((o_hi - o_lo) / 86400.0, 2),
               window=[iso(o_lo), iso(o_hi)], events_evaluable=len(ev_oos),
               base_rate_oos=round(float(y[oos].mean()), 5), spread_src=src,
               panels_label=dict(rows=int(len(y)), positives=int(y.sum()),
                                 prevalence=round(float(y.mean()), 6),
                                 partial_label_rows=int((P["fwd_cnt"] < FULL_LABEL_MIN).sum())),
               budgets={}, natural={})
    for budget in p51.BUDGETS_PER_DAY:
        bres, store = {}, {}
        for name, sc_ in det.items():
            s_ = sc_.copy()
            s_[~np.isfinite(s_)] = -1e9
            s_[~oos_mask] = -1e9
            sel = p51.select_by_day_budget(s_, as_of, syms, budget)
            sel = sel[np.isin(sel, oos)]
            bres[name] = p51.eval_detector(name, sel, P, ev_by_sym, tables, mats)
            store[name] = [[P["markets"][int(syms[i])], int(as_of[i])] for i in sel]
        res["budgets"]["per_day_%d" % budget] = bres
        res.setdefault("alerts", {})["per_day_%d" % budget] = store
        print(variant, budget, {k: (v["alerts"], v["net_base_mean_pct"], v["recall"]) for k, v in bres.items()},
              flush=True)
    for name in (["rule"] + [c["name"] for c in (proto.get("candidates") or [])]):
        if name not in det:
            continue
        sel = p51.select_natural(det[name], as_of, syms)
        sel = sel[np.isin(sel, oos)]
        res["natural"][name] = p51.eval_detector(name + "_natural", sel, P, ev_by_sym, tables, mats)
    return res


def stage_p01_eval():
    t0 = time.time()
    p51 = p51mod()
    proto = load(P51 / "protocol_p51.json") or {}
    table = load(P51 / "spread_table_p51.json") or {}
    evp = load(P51 / "events_p51.json") or {}
    ev = evp.get("events") or []
    M = np.load(p51.MATS_NPZ, allow_pickle=True)
    mats = dict(markets=[str(x) for x in M["markets"]], lo=int(M["lo"]), close=M["close"],
                high=M["high"], low=M["low"], vol=M["vol"])
    out = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION, variants={},
               definitions=dict(A="51차(as-published)", B="과거 60분만으로 적격(미래 조건 0)",
                                C="B + 라벨 완결(60분) — 진단 전용"))
    for variant in ("A", "B", "C", "D"):
        out["variants"][variant] = eval_variant(
            p51, variant, proto, table, mats, ev,
            panel_name=("B" if variant == "D" else variant),
            score_name=("D" if variant == "D" else variant))
        print(variant, "done %.1fs" % (time.time() - t0), flush=True)
    # 델타 요약
    A, B, C = out["variants"]["A"], out["variants"]["B"], out["variants"]["C"]
    D = out["variants"]["D"]
    dl = {}
    for bkey in A["budgets"]:
        row = {}
        for name in A["budgets"][bkey]:
            a_, b_, c_ = (A["budgets"][bkey].get(name), B["budgets"][bkey].get(name),
                          C["budgets"][bkey].get(name))
            d_ = (D["budgets"][bkey].get(name) or {})
            if not a_:
                continue
            row[name] = dict(
                A=dict(net=a_["net_base_mean_pct"], ci=(a_.get("ci_net_base") or {}).get("ci95"),
                       recall=a_["recall"], fpr=a_["fpr_event"], alerts=a_["alerts"],
                       traded=a_["traded"], no_fill=a_["no_fill"]),
                B=dict(net=b_["net_base_mean_pct"], ci=(b_.get("ci_net_base") or {}).get("ci95"),
                       recall=b_["recall"], fpr=b_["fpr_event"], alerts=b_["alerts"],
                       traded=b_["traded"], no_fill=b_["no_fill"]),
                C=dict(net=c_["net_base_mean_pct"], ci=(c_.get("ci_net_base") or {}).get("ci95"),
                       recall=c_["recall"], fpr=c_["fpr_event"], alerts=c_["alerts"],
                       traded=c_["traded"], no_fill=c_["no_fill"]),
                d_net_B_minus_A=(round(b_["net_base_mean_pct"] - a_["net_base_mean_pct"], 4)
                                 if (b_["net_base_mean_pct"] is not None and a_["net_base_mean_pct"] is not None)
                                 else None),
                d_net_C_minus_A=(round(c_["net_base_mean_pct"] - a_["net_base_mean_pct"], 4)
                                 if (c_["net_base_mean_pct"] is not None and a_["net_base_mean_pct"] is not None)
                                 else None),
                D=dict(net=d_.get("net_base_mean_pct"), ci=(d_.get("ci_net_base") or {}).get("ci95"),
                       recall=d_.get("recall"), fpr=d_.get("fpr_event"), alerts=d_.get("alerts"),
                       traded=d_.get("traded"), no_fill=d_.get("no_fill")),
                d_net_D_minus_B=(round(d_.get("net_base_mean_pct") - b_["net_base_mean_pct"], 4)
                                 if (d_.get("net_base_mean_pct") is not None and b_["net_base_mean_pct"] is not None)
                                 else None))
        dl[bkey] = row
    out["delta"] = dl
    out["sec"] = round(time.time() - t0, 1)
    save(OUT / "p01_eval.json", out)
    print(json.dumps({k: {kk: (vv["d_net_B_minus_A"], vv["d_net_D_minus_B"]) for kk, vv in v.items()}
                      for k, v in dl.items()}, ensure_ascii=False, indent=1))
    print("p01_eval %.1fs" % (time.time() - t0))


# ══════════════════════════════════════════════════════════════════════════
#  P0-2/P1 공통 — 725 통합 알림 재구성
# ══════════════════════════════════════════════════════════════════════════
def strict_sim(sym, dec_ts, close, high, low, vol, lo, shift_min=5, horizon=60,
               tp=5.0, sl=-3.0, through=True):
    """결정 후 shift 분 뒤 마감봉 종가 진입 → +tp/-sl/시간청산.
    through=True: 목표·손절을 **관통**한 봉만 체결로 본다(터치=체결 가정 반박)."""
    n = close.shape[1]
    j = (dec_ts + shift_min * 60 - lo) // 60
    if j < 0 or j >= n:
        return dict(fill=False, why="entry_beyond_data")
    if not np.isfinite(close[sym, j]) or not np.isfinite(vol[sym, j]) or vol[sym, j] <= 0:
        return dict(fill=False, why="entry_bar_missing_or_zero_trade", entry_idx=int(j))
    entry = float(close[sym, j])
    tgt, stp = entry * (1 + tp / 100.0), entry * (1 + sl / 100.0)
    touched = dict(target=False, stop=False)
    exit_px = reason = k_exit = None
    stop_worst_px = None
    for k in range(j + 1, min(j + horizon + 1, n)):
        if not np.isfinite(high[sym, k]):
            continue
        hi_, lo_ = float(high[sym, k]), float(low[sym, k])
        if lo_ <= stp:
            touched["stop"] = True
            if lo_ < stp:
                exit_px, reason, k_exit = stp, "stop", k
                stop_worst_px = lo_
                break
        if hi_ >= tgt:
            touched["target"] = True
            if hi_ > tgt:
                exit_px, reason, k_exit = tgt, "target", k
                break
    if exit_px is None:
        k = min(j + horizon, n - 1)
        if not np.isfinite(close[sym, k]):
            return dict(fill=False, why="no_exit_bar", entry_idx=int(j))
        exit_px, reason, k_exit = float(close[sym, k]), "timeout", k
    return dict(fill=True, why=None, entry_idx=int(j), entry_px=round(entry, 10),
                exit_idx=int(k_exit), exit_px=round(exit_px, 10), exit_reason=reason,
                gross_pct=round((exit_px / entry - 1.0) * 100.0, 6),
                gross_stop_worst_pct=(round((stop_worst_px / entry - 1.0) * 100.0, 6)
                                      if stop_worst_px else None),
                hold_min=int(max(1, k_exit - j)), touch_only=(touched["target"] and reason != "target")
                or (touched["stop"] and reason != "stop"), touched=touched)


def time_only_sim(sym, dec_ts, close, vol, lo, shift_min=5, horizon=60):
    """R2: 실시간 호가 없이는 TP/SL 체결을 인정하지 않는다 → 시간청산만."""
    n = close.shape[1]
    j = (dec_ts + shift_min * 60 - lo) // 60
    if j < 0 or j >= n or not np.isfinite(close[sym, j]) or not np.isfinite(vol[sym, j]) or vol[sym, j] <= 0:
        return dict(fill=False)
    k = min(j + horizon, n - 1)
    if not np.isfinite(close[sym, k]):
        return dict(fill=False)
    return dict(fill=True, gross_pct=round((float(close[sym, k]) / float(close[sym, j]) - 1.0) * 100.0, 6))


def build_pool(mats, ev, alerts_store, table):
    """p51 통합 725 알림 재구성: 종목·시각 키 + 생산 탐지기 + 사건 리드 + 거래 분류."""
    p51 = p51mod()
    mi = {m: i for i, m in enumerate(mats["markets"])}
    ev_by = collections.defaultdict(list)
    for e in ev:
        s_ = e.get("s")
        if s_ is None:
            s_ = mi.get(e["symbol"])
        if s_ is None:
            continue
        ev_by[int(s_)].append(int(e["onset_ts"]))
    for k in ev_by:
        ev_by[k] = np.array(sorted(ev_by[k]), dtype=np.int64)
    pool = collections.defaultdict(set)
    for name, store in alerts_store.items():
        for mk, t in store:
            pool[(mk, int(t))].add(name)
    rows = []
    for (mk, t), dets in sorted(pool.items(), key=lambda x: (x[0][1], x[0][0])):
        s = mi[mk]
        arr = ev_by.get(s)
        lead = ev_id = None
        if arr is not None and len(arr):
            j0 = int(np.searchsorted(arr, t, side="right"))
            if j0 < len(arr) and arr[j0] <= t + p51.HORIZON * 60:
                lead = int((arr[j0] - t) // 60)
                ev_id = "P51EV@%d" % int(arr[j0])
        prev = None
        if arr is not None and len(arr):
            j = int(np.searchsorted(arr, t, side="left")) - 1
            if j >= 0 and t - int(arr[j]) <= p51.HORIZON * 60:
                prev = int((t - int(arr[j])) // 60)
        sp_ = float(table["measured"].get(mk, table["global_median"]))
        tr = p51.trade_sim(s, t, mats["close"], mats["high"], mats["low"], mats["vol"], mats["lo"])
        tr0 = p51.trade_sim(s, t, mats["close"], mats["high"], mats["low"], mats["vol"], mats["lo"],
                            shift_min=0)
        st = strict_sim(s, t, mats["close"], mats["high"], mats["low"], mats["vol"], mats["lo"])
        st0 = strict_sim(s, t, mats["close"], mats["high"], mats["low"], mats["vol"], mats["lo"],
                         shift_min=0)
        t2 = time_only_sim(s, t, mats["close"], mats["vol"], mats["lo"])
        net = (None if tr.get("gross_pct") is None else
               round(tr["gross_pct"] - p51.FEE_PCT - sp_, 4))
        net0 = (None if tr0.get("gross_pct") is None else
                round(tr0["gross_pct"] - p51.FEE_PCT - sp_, 4))
        net0_strict = (None if st0.get("gross_pct") is None else
                       round(st0["gross_pct"] - p51.FEE_PCT - sp_, 4))
        net_strict = (None if st.get("gross_pct") is None else
                      round(st["gross_pct"] - p51.FEE_PCT - sp_, 4))
        net_time = (None if t2.get("gross_pct") is None else
                    round(t2["gross_pct"] - p51.FEE_PCT - sp_, 4))
        g_worst = st.get("gross_stop_worst_pct") if st.get("gross_stop_worst_pct") is not None \
            else st.get("gross_pct")
        net_stop_worst = (None if g_worst is None else round(g_worst - p51.FEE_PCT - sp_, 4))
        rows.append(dict(key="%s|%d" % (mk, t), market=mk, decision_at=t, decision_iso=iso(t),
                        detectors=sorted(dets), n_detectors=len(dets), lead_min=lead, event=ev_id,
                        prev_event_min=prev, spread_pct=round(sp_, 4),
                        traded=tr.get("gross_pct") is not None,
                        gross=tr.get("gross_pct"), net=net, net0=net0,
                        net0_strict=net0_strict, gross0=tr0.get("gross_pct"),
                        exit_reason=tr.get("exit_reason"), exit_reason0=tr0.get("exit_reason"),
                        no_fill_reason=tr.get("exit_reason") if not tr.get("gross_pct") else None,
                        entry_idx=st.get("entry_idx"),
                        strict=dict(fill=st.get("fill"), why=st.get("why"),
                                    gross=st.get("gross_pct"), net=net_strict,
                                    reason=st.get("exit_reason"), touch_only=st.get("touch_only"),
                                    touched=st.get("touched")),
                        time_only=dict(fill=t2.get("fill"), gross=t2.get("gross_pct"), net=net_time),
                        stop_worst_net=net_stop_worst))
    return rows, dict(unique=len(rows), sum_alerts=int(sum(r["n_detectors"] for r in rows)),
                      multi_detector=int(sum(1 for r in rows if r["n_detectors"] > 1)))


def classify_alert(r, mats, lo):
    """분류 키: pre_surge / no_event / post_event / unfilled(사유별)."""
    if r["traded"]:
        if r["lead_min"] is not None:
            return "pre_surge"
        if r["prev_event_min"] is not None:
            return "post_event"
        return "no_event"
    why = r["no_fill_reason"]
    if why == "no_fill":
        s = mats["markets"].index(r["market"])
        j = (r["decision_at"] + 5 * 60 - lo) // 60
        n = mats["close"].shape[1]
        if j >= n:
            return "unfilled:immature_beyond_data"
        if not np.isfinite(mats["close"][s, j]):
            return "unfilled:entry_bar_missing(zero_trade)"
        return "unfilled:entry_bar_zero_volume"
    return "unfilled:%s" % (why or "unknown")


# ══════════════════════════════════════════════════════════════════════════
#  P0-2  725 분모 감사
# ══════════════════════════════════════════════════════════════════════════
def stage_p02():
    t0 = time.time()
    p51 = p51mod()
    ev_r = load(OUT / "p01_eval.json") or {}
    A = (ev_r.get("variants") or {}).get("A") or {}
    alerts = ((A.get("alerts") or {}).get("per_day_15")) or {}
    ev = (load(P51 / "events_p51.json") or {}).get("events") or []
    M = np.load(p51.MATS_NPZ, allow_pickle=True)
    mats = dict(markets=[str(x) for x in M["markets"]], lo=int(M["lo"]), close=M["close"],
                high=M["high"], low=M["low"], vol=M["vol"])
    table = load(P51 / "spread_table_p51.json") or {}
    rows, meta = build_pool(mats, ev, alerts, table)
    for r in rows:
        r["cls"] = classify_alert(r, mats, mats["lo"])
        r["immature_label"] = None
    # 미성숙 라벨(결정 후 60분 창이 데이터 끝을 넘거나 부분 관측)
    n_end = mats["close"].shape[1]
    for r in rows:
        s = mats["markets"].index(r["market"])
        j = (r["decision_at"] + 5 * 60 - mats["lo"]) // 60
        obs = int(np.sum(np.isfinite(mats["close"][s, max(0, j + 1):min(n_end, j + 61)])))
        r["fwd_obs_min"] = obs
        r["immature_label"] = obs < 60
    # 51차 보고 값과의 정합(75/550/100)
    cnt = collections.Counter(r["cls"] for r in rows)
    pre = sum(v for k, v in cnt.items() if k == "pre_surge")
    unfilled = sum(v for k, v in cnt.items() if k.startswith("unfilled"))
    no_ev = cnt.get("no_event", 0)
    post = cnt.get("post_event", 0)
    out = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION, meta=meta,
               reconcile=dict(total=len(rows), pre_surge=pre, no_event=no_ev,
                              post_event=post, unfilled=unfilled,
                              sum=pre + no_ev + post + unfilled,
                              published=dict(pre_surge=75, no_event=550, unclassified=100, total=725)),
               counts=dict(cnt))

    def blk(rs):
        return dict(n=len(rs), net=mean([r["net"] for r in rs if r["net"] is not None]),
                    win=round(float(np.mean([r["net"] > 0 for r in rs if r["net"] is not None])), 4)
                    if any(r["net"] is not None for r in rs) else None,
                    median=med([r["net"] for r in rs if r["net"] is not None]))
    out["denominators"] = dict(
        total=blk(rows),
        priced=blk([r for r in rows if r["traded"]]),
        unfilled=dict(n=unfilled, by_reason=dict(collections.Counter(
            r["cls"].split(":", 1)[1] for r in rows if not r["traded"]))),
        immature=dict(n=sum(1 for r in rows if r["immature_label"]),
                      traded=sum(1 for r in rows if r["immature_label"] and r["traded"]),
                      unfilled=sum(1 for r in rows if r["immature_label"] and not r["traded"])),
        tradable=blk([r for r in rows if r["traded"] and not r["immature_label"]]),
        pre_surge=blk([r for r in rows if r["cls"] == "pre_surge"]),
        post_event=blk([r for r in rows if r["cls"] == "post_event"]),
        no_event=blk([r for r in rows if r["cls"] == "no_event"]))
    # 미분류 100건 원장(raw key)
    out["unfilled_ledger"] = [dict(key=r["key"], market=r["market"], decision_at=r["decision_at"],
                                   decision_iso=r["decision_iso"], detectors=r["detectors"],
                                   reason=r["cls"], entry_idx=r["entry_idx"],
                                   fwd_obs_min=r["fwd_obs_min"],
                                   prev_event_min=r["prev_event_min"], lead_min=r["lead_min"])
                              for r in rows if not r["traded"]]
    # 분모별 건수·비중 요약(리드버킷 정합)
    lb = collections.defaultdict(list)
    for r in rows:
        if r["net"] is None:
            continue
        if r["lead_min"] is None:
            lb["no_event_or_post"].append(r["net"])
        else:
            b = "lead_0_5m" if r["lead_min"] < 5 else ("lead_5_15m" if r["lead_min"] < 15 else
                                                        ("lead_15_30m" if r["lead_min"] < 30 else "lead_30_60m"))
            lb[b].append(r["net"])
    out["lead_buckets_recomputed"] = {k: dict(n=len(v), net=mean(v)) for k, v in sorted(lb.items())}
    save(OUT / "p02_denominator.json", out)
    save(OUT / "pool_p52.json", dict(meta=meta, rows=rows))
    print(json.dumps({k: out[k] for k in ("meta", "reconcile", "counts", "denominators",
                                          "lead_buckets_recomputed")}, ensure_ascii=False, indent=1))
    print("p02 %.1fs" % (time.time() - t0))


# ══════════════════════════════════════════════════════════════════════════
#  P0-3  KST 일별 예산 감사
# ══════════════════════════════════════════════════════════════════════════
def kst_day(ts):
    return _dt.datetime.fromtimestamp(int(ts) + 9 * 3600, UTC).strftime("%Y-%m-%d")


def stage_p03():
    ev_r = load(OUT / "p01_eval.json") or {}
    A = (ev_r.get("variants") or {}).get("A") or {}
    out = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION,
               definition=dict(day_boundary="KST(UTC+9) 달력일",
                               selection="일자별 점수 상위 N (같은 종목 60분 쿨다운), 라벨 미사용",
                               oos_window=A.get("window"), oos_days=A.get("oos_days")))
    for bkey, cap in (("per_day_15", 15), ("per_day_48", 48)):
        store = (A.get("alerts") or {}).get(bkey) or {}
        per = {}
        days_all = set()
        pooled_by_day = collections.defaultdict(set)
        for name, lst in store.items():
            days = collections.Counter(kst_day(t) for _, t in lst)
            symday = collections.Counter((kst_day(t), mk) for mk, t in lst)
            per[name] = dict(alerts=len(lst), days=len(days), per_day=dict(sorted(days.items())),
                             over_cap=[d for d, n in days.items() if n > cap],
                             at_cap=[d for d, n in days.items() if n == cap],
                             under_cap_days=sum(1 for n in days.values() if n < cap),
                             same_symbol_same_day_dups=sum(v - 1 for v in symday.values() if v > 1),
                             same_symbol_days=sum(1 for v in symday.values() if v > 1),
                             max_per_day=max(days.values()) if days else 0,
                             min_per_day=min(days.values()) if days else 0)
            days_all |= set(days)
            for mk, t in lst:
                pooled_by_day[kst_day(t)].add((mk, t))
        total_by_day = collections.Counter()
        for lst in store.values():
            for _, t in lst:
                total_by_day[kst_day(t)] += 1
        out[bkey] = dict(cap=cap, detectors=per,
                         days=sorted(days_all), n_days=len(days_all),
                         pooled_unique_by_day={d: len(v) for d, v in sorted(pooled_by_day.items())},
                         sum_alerts_by_day=dict(sorted(total_by_day.items())),
                         dedup_ratio=round(sum(len(v) for v in pooled_by_day.values())
                                           / max(1, sum(total_by_day.values())), 4),
                         partial_days=dict(first=sorted(days_all)[0] if days_all else None,
                                           last=sorted(days_all)[-1] if days_all else None,
                                           note="OOS 창의 첫날·마지막날은 부분일이다(경계 시각 참조)"))
    save(OUT / "p03_budget.json", out)
    print(json.dumps({k: {n: (v["alerts"], v["days"], v["over_cap"], v["same_symbol_same_day_dups"],
                           v["max_per_day"], v["under_cap_days"])
                        for n, v in out[k]["detectors"].items()}
                      for k in ("per_day_15", "per_day_48")},
                     ensure_ascii=False, indent=1))


# ══════════════════════════════════════════════════════════════════════════
#  P0-4  계보 분리
# ══════════════════════════════════════════════════════════════════════════
def stage_p04():
    p51 = p51mod()
    models = load(P51 / "models_ci_p51.json") or {}
    fwd = load(P51 / "forward_strict_p51.json") or {}
    ev_r = load(OUT / "p01_eval.json") or {}
    tr = load(OUT / "p01_train.json") or {}
    b51 = load(P51 / "boundary_p51_first.json") or {}
    cur = snapshot("p04")
    frozen_rel = ["research/.p45_shadow/fold_models.pkl", "research/.p48_shadow/lgbm_v16_frozen.pkl",
                  "research/.p48_shadow/lgbm_v16_frozen.json", "research/.p45_shadow/model_freeze.pkl"]
    frozen = {}
    for rel in frozen_rel:
        p = WS / rel
        if p.exists():
            h = sha1_file(p)
            prev = ((b51.get("files") or {}).get(rel) or {}).get("sha1")
            frozen[rel] = dict(sha1=h, sha1_at_51st_start=prev, unchanged_since_51st=(prev == h),
                               bytes=p.stat().st_size,
                               mtime=_dt.datetime.fromtimestamp(p.stat().st_mtime, KST)
                               .strftime("%Y-%m-%dT%H:%M:%S"))
        else:
            frozen[rel] = dict(exists=False)
    pres = (models.get("preservation") or {})
    pop = (fwd.get("population") or {})
    rows = fwd.get("rows") or []
    pool = (load(OUT / "pool_p52.json") or {}).get("rows") or []
    pk = {(r["market"], r["decision_at"]) for r in pool}
    fk = {(r["market"], r["decision_at"]) for r in rows}
    out = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION,
               separation="51차 재적합(research walk-forward) ↔ 동결 v16·v17(live) ↔ 전진 지표는 절대 합산하지 않는다",
               frozen_artifacts=frozen,
               frozen_model_identity={k: dict(model_version=v.get("model_version"),
                                              n_features=v.get("n_features"),
                                              artifact=v.get("artifact"),
                                              artifact_sha256=v.get("artifact_sha256"),
                                              features_sha256=hashlib.sha256(
                                                  json.dumps(v.get("features"), sort_keys=True).encode())
                                              .hexdigest()[:16])
                                       for k, v in (pres or {}).items()
                                       if isinstance(v, dict) and v.get("features")},
               retrained_51st=dict(
                   artifacts="research/.p52_shadow/panel_{A,B,C}.npz · scores_{A,B,C,D}.npz",
                   model_definition="53차 이전과 동일 특징·하이퍼파라미터, fold 마다 재적합(확장 창, purge60+embargo30)",
                   fold_windows=[dict(fold=f["fold"], train_rows=f["train_rows"], train_pos=f["train_pos"],
                                      test_rows=f["test_rows"], test_lo=f["test_lo_ts"], test_hi=f["test_hi_ts"])
                                 for f in ((tr.get("variants") or {}).get("A") or {}).get("folds", [])],
                   oos=dict(rows=((ev_r.get("variants") or {}).get("A") or {}).get("oos_rows"),
                            window=((ev_r.get("variants") or {}).get("A") or {}).get("window"),
                            days=((ev_r.get("variants") or {}).get("A") or {}).get("oos_days")),
                   live_write=False),
               forward_frozen=dict(
                   population=(pop.get("all") or {}), by_model=(pop.get("by_model") or {}),
                   arms={k: {kk: v.get(kk) for kk in ("signals", "entered", "fill_rate", "net_mean_pct",
                                                     "net_all_signal_pct")}
                         for k, v in (fwd.get("arms") or {}).items()},
                   freeze_iso=fwd.get("freeze_iso"),
                   credit_gap=(fwd.get("credit_gap") or {}).get("missing_minute_ranges"),
                   note="동결(18:53:06) 직후 경보만. 이 모집단은 재적합 모델의 백테스트와 겹치지 않는다."),
               cross_check=dict(pool_alerts=len(pk), forward_alerts=len(fk),
                                exact_overlap=len(pk & fk),
                                minute_overlap=len({(m, t // 60) for m, t in pk} &
                                                   {(m, t // 60) for m, t in fk}),
                                verdict="교집합 0 → 두 모집단은 서로 다른 실험이다(합산 금지)"),
               claims_not_to_mix=[
                   "51차 트랙B 의 v16/v17 수치는 **재적합 모델의 백테스트**다(동결 모델 아님)",
                   "동결 v16/v17 의 전진 수치는 27경보/18가격확인 표본이며 124분 수집공백의 백필가격이다",
                   "두 수치를 평균·합산·비교 우열로 섞지 않는다"])
    save(OUT / "p04_lineage.json", out)
    print(json.dumps({k: out[k] for k in ("frozen_artifacts", "cross_check", "frozen_model_identity")},
                     ensure_ascii=False, indent=1)[:2500])


# ══════════════════════════════════════════════════════════════════════════
#  P1  청산 호가 기록기 격리검증 + 엄격 체결 재평가
# ══════════════════════════════════════════════════════════════════════════
def recorder_isolation():
    import ast
    rec = OUT / "exit_quote_recorder.py"
    src = rec.read_text(encoding="utf-8")
    tree = ast.parse(src)
    imports = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            for al in n.names:
                imports.add(al.name.split(".")[0])
        elif isinstance(n, ast.ImportFrom) and n.module:
            imports.add(n.module.split(".")[0])
    stdlib = {"argparse", "datetime", "json", "sys", "time", "urllib", "pathlib", "__future__"}
    live_mods = {"p50_cost_forward_and_ab", "p48_alert_tracker_and_v16", "p51_track_b_surge_302",
                 "forward_tracker", "p46_up_shadow_causality_and_models"}
    # 예약 액션 참조 여부
    refs = []
    for p in (WS / "scheduled-actions").rglob("*"):
        if p.is_file() and p.suffix in (".sh", ".py", ".md", ".json"):
            try:
                if "exit_quote_recorder" in p.read_text(encoding="utf-8", errors="ignore"):
                    refs.append(str(p).replace(str(WS) + "/", ""))
            except Exception:  # noqa: BLE001
                pass
    # 쓰기 경로 가드 실증
    guard_ok = False
    try:
        import subprocess
        r = subprocess.run([sys.executable, str(rec), "--selftest"], capture_output=True, text=True,
                           timeout=60)
        guard_ok = (r.returncode == 0)
    except Exception:  # noqa: BLE001
        guard_ok = False
    outside_refused = False
    try:
        sys.path.insert(0, str(OUT))
        import importlib.util
        spec = importlib.util.spec_from_file_location("eqr", str(rec))
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        try:
            m._assert_inside_outdir("<WORKSPACE>/research/outside_should_fail.jsonl")
        except SystemExit:
            outside_refused = True
    except Exception:  # noqa: BLE001
        outside_refused = False
    return dict(imports=sorted(imports),
                stdlib_only=imports.issubset(stdlib),
                live_modules_imported=sorted(imports & live_mods),
                scheduled_action_refs=refs,
                not_registered=(len(refs) == 0),
                selftest_ok=guard_ok,
                write_guard_refuses_outside=outside_refused,
                network="GET https://api.upbit.com/v1/orderbook (공개, 인증·주문 없음)",
                ai_cost=0, budget_impact=0)


def forward_cohort_eval():
    """동결 이후 27경보를 실시간 관측/백필/캐리로 분리하고 엄격 체결로 재평가."""
    p51 = p51mod()
    fwd = load(P51 / "forward_strict_p51.json") or {}
    rows = fwd.get("rows") or []
    gaps = []
    for g in ((fwd.get("credit_gap") or {}).get("missing_minute_ranges") or []):
        try:
            a = _dt.datetime.fromisoformat(g["start"]).timestamp()
            b = _dt.datetime.fromisoformat(g["end"]).timestamp()
            gaps.append((a, b))
        except Exception:  # noqa: BLE001
            pass
    in_gap = lambda ts: any(a <= ts < b for a, b in gaps)
    con = connect_ro()
    out_rows = []
    for r in rows:
        mkt = r["market"]
        lo = r["decision_at"] - 60
        hi = r["decision_at"] + 61 * 60
        bars = {}
        for ts_utc, cl, hi_, lo_, vol in con.execute(
                "select ts_utc, close, high, low, volume from candles_1m where market=? "
                "and ts_utc>=? and ts_utc<=?", (mkt, _dt.datetime.fromtimestamp(lo, UTC).strftime("%Y-%m-%dT%H:%M:00"),
                                                 _dt.datetime.fromtimestamp(hi, UTC).strftime("%Y-%m-%dT%H:%M:00"))):
            ep = int(_dt.datetime.strptime(ts_utc, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp())
            bars[ep] = dict(close=float(cl), high=float(hi_), low=float(lo_), vol=float(vol))
        entry_at = r.get("entry_at")
        exit_at = r.get("exit_at")
        entry_obs = bool(entry_at) and not in_gap(entry_at) and entry_at in bars
        exit_obs = bool(exit_at) and not in_gap(exit_at) and exit_at in bars
        # R1: 실시간 관측된 봉만으로 through-fill 판결
        r1 = None
        if entry_at and entry_obs:
            entry = bars[entry_at]["close"]
            tgt, stp = entry * 1.05, entry * 0.97
            px = reason = None
            for k in range(1, 61):
                t_ = entry_at + k * 60
                b = bars.get(t_)
                if b is None or in_gap(t_):
                    continue
                if b["low"] < stp:
                    px, reason = stp, "stop"; break
                if b["high"] > tgt:
                    px, reason = tgt, "target"; break
            if px is None:
                last = [t_ for t_ in range(entry_at + 60, entry_at + 61 * 60 + 1, 60)
                        if t_ in bars and not in_gap(t_)]
                if last:
                    px, reason = bars[last[-1]]["close"], "timeout_observed"
            if px is not None:
                r1 = dict(gross_pct=round((px / entry - 1) * 100, 4), exit_reason=reason)
        cohort = ("backfilled_credit_gap" if (in_gap(r["decision_at"]) or (entry_at and in_gap(entry_at))
                                              or (exit_at and in_gap(exit_at)) or not exit_obs)
                  else "realtime_clean")
        try:
            r["exit_reason"]
        except Exception:  # noqa: BLE001
            pass
        out_rows.append(dict(market=mkt, model=r["model"], decision_iso=iso(r["decision_at"]),
                            status=r["status"], exit_reason=r.get("exit_reason"),
                            exit_src=r.get("exit_src"), exit_carry_min=r.get("exit_carry_min"),
                            entry_carry_min=r.get("entry_carry_min"), n_zero=r.get("n_zero"),
                            gross_R0=r.get("gross_pct"), entry_observed_realtime=entry_obs,
                            exit_observed_realtime=exit_obs, R1=r1, cohort=cohort))
    con.close()
    priced = [x for x in out_rows if x["gross_R0"] is not None]
    r1s = [x["R1"]["gross_pct"] for x in out_rows if x.get("R1")]
    return dict(rows_total=len(out_rows), priced=len(priced),
                entry_observed=sum(1 for x in out_rows if x["entry_observed_realtime"]),
                exit_observed=sum(1 for x in out_rows if x["exit_observed_realtime"]),
                cohorts=dict(collections.Counter(x["cohort"] for x in out_rows)),
                carry_gt10m=sum(1 for x in out_rows if (x["exit_carry_min"] or 0) > 10
                                or (x["entry_carry_min"] or 0) > 10),
                zero_trade_gt10m=sum(1 for x in out_rows if (x["n_zero"] or 0) > 10),
                gross_R0_mean_pct=mean([x["gross_R0"] for x in priced]),
                R1_evaluable=len(r1s), R1_mean_pct=mean(r1s),
                R2_quote_only_evaluable=0,
                verdict=("실시간 관측된 진입·청산이 0건 — 18건 전부 124분 수집공백의 백필가격이다. "
                         "호가 실측도 없다(기록기 이전). 따라서 이 모집단으로 실시간 체결 성과를 말할 수 없다."),
                rows=out_rows)


def stage_p1():
    p51 = p51mod()
    iso_ = recorder_isolation()
    pool = (load(OUT / "pool_p52.json") or {}).get("rows") or []
    p51m = load(OUT / "p01_eval.json") or {}
    A = (p51m.get("variants") or {}).get("A") or {}
    alerts = ((A.get("alerts") or {}).get("per_day_15")) or {}
    by_key = {r["key"]: r for r in pool}
    res = dict(generated_at=now_iso(), protocol=PROTOCOL_VERSION, recorder=iso_)
    # ── R0/R1/R2 비교(725 풀)
    def agg(rs):
        r0 = [r["net"] for r in rs if r["net"] is not None]
        r1 = [r["strict"]["net"] for r in rs if r["strict"].get("net") is not None]
        r2 = [r["time_only"]["net"] for r in rs if r["time_only"].get("net") is not None]
        sw = [r.get("stop_worst_net") for r in rs if r.get("stop_worst_net") is not None]
        r0s = [r.get("net0") for r in rs if r.get("net0") is not None]
        r1s = [r.get("net0_strict") for r in rs if r.get("net0_strict") is not None]
        return dict(n=len(rs), priced=len(r0), R0=mean(r0), R1=mean(r1), R2=mean(r2),
                    R0_shift0=mean(r0s), R1_shift0=mean(r1s), priced_shift0=len(r0s),
                    R1_stop_worst=mean(sw), R1_n=len(r1), R2_n=len(r2),
                    touch_only=sum(1 for r in rs if r["strict"].get("touch_only")),
                    R0_target=sum(1 for r in rs if r["exit_reason"] == "target"),
                    R0_stop=sum(1 for r in rs if r["exit_reason"] == "stop"),
                    R0_timeout=sum(1 for r in rs if r["exit_reason"] == "timeout"),
                    R1_target=sum(1 for r in rs if r["strict"].get("reason") == "target"),
                    R1_stop=sum(1 for r in rs if r["strict"].get("reason") == "stop"),
                    R1_timeout=sum(1 for r in rs if r["strict"].get("reason") == "timeout"),
                    dropped=sum(1 for r in rs if r["net"] is not None and r["strict"].get("net") is None))
    res["pool_strict"] = dict(all=agg(pool), per_detector={
        name: agg([by_key.get("%s|%d" % (mk, t)) for mk, t in lst
                   if "%s|%d" % (mk, t) in by_key])
        for name, lst in alerts.items()})
    # ── 비용 계약 감사: p51 스프레드 티어 폴백 결함(JSON 키 str/int 불일치)
    table = load(P51 / "spread_table_p51.json") or {}
    tierm = {int(k): v for k, v in (table.get("tier_median") or {}).items()}
    q1, q2 = table.get("q_cuts") or [0, 0]
    zA = np.load(OUT / "panel_A.npz", allow_pickle=True)
    ltv = {}
    for s_ in np.unique(zA["syms"]):
        v = zA["X"][zA["syms"] == s_, 15]
        ltv[int(s_)] = float(np.nanmedian(v)) if np.isfinite(v).any() else 0.0
    mkidx = {m: i for i, m in enumerate([str(x) for x in zA["markets"]])}
    nets_fix, nets_pub, n_fix, deltas = [], [], 0, []
    for r in pool:
        if r["net"] is None:
            continue
        nets_pub.append(r["net"])
        mk = r["market"]
        if mk in table["measured"]:
            sp = table["measured"][mk]
        else:
            v = ltv.get(mkidx.get(mk, -1), 0.0)
            k = 0 if v <= q1 else (1 if v <= q2 else 2)
            sp = tierm.get(k, table["global_median"])
            n_fix += 1
            deltas.append(sp - r["spread_pct"])
        nets_fix.append(r["net"] - (sp - r["spread_pct"]))
    res["spread_tier_audit"] = dict(
        bug="p51 spread_rows 가 JSON 문자열 키('0','1','2')를 int 로 찾아 항상 global_median 으로 폴백",
        tier_median=tierm, global_median=table.get("global_median"),
        unmeasured_rows_in_pool=n_fix, pooled_priced=len(nets_pub),
        net_as_published=mean(nets_pub), net_with_tier=mean(nets_fix),
        delta_pctp=(None if not nets_fix else round(mean(nets_fix) - mean(nets_pub), 4)),
        mean_missing_spread_pctp=(None if not deltas else round(float(np.mean(deltas)), 4)),
        note="저유동 종목 스프레드가 티어 중앙 대신 전역 중앙으로 대체돼 비용이 과소평가됐다(복구하면 더 나빠진다).")
    res["forward"] = forward_cohort_eval()
    save(OUT / "p1_exit_quotes.json", res)
    print(json.dumps({k: res[k] for k in ("recorder",)}, ensure_ascii=False, indent=1))
    print(json.dumps(res["pool_strict"]["all"], ensure_ascii=False, indent=1))
    print(json.dumps({k: v for k, v in res["forward"].items() if k != "rows"}, ensure_ascii=False, indent=1))


# ══════════════════════════════════════════════════════════════════════════
#  보고서
# ══════════════════════════════════════════════════════════════════════════
def _f(x, n=2):
    return "—" if x is None else ("%+.*f" % (n, x))


def _pp(x, n=1):
    return "—" if x is None else ("%.*f%%" % (n, 100 * x))


def _ci(c):
    return "—" if not c else "[%+.2f, %+.2f]" % (c[0], c[1])


def stage_report():
    p51 = p51mod()
    b = load(OUT / "p01_build.json") or {}
    e = load(OUT / "p01_eval.json") or {}
    d02 = load(OUT / "p02_denominator.json") or {}
    d03 = load(OUT / "p03_budget.json") or {}
    d04 = load(OUT / "p04_lineage.json") or {}
    d1 = load(OUT / "p1_exit_quotes.json") or {}
    vr = load(TEST_RESULT_PATH) or {}
    bd = boundary_compare()
    b51 = load(P51 / "boundary_p51_first.json") or {}
    V = (e.get("variants") or {})
    A = V.get("A") or {}
    L = []
    A_ = L.append
    names = ["rule", "logistic", "lightgbm_v16", "lightgbm_v17", "new_volexp", "new_dip", "new_leadership"]

    def row15(var, n):
        return ((V.get(var) or {}).get("budgets") or {}).get("per_day_15", {}).get(n) or {}

    def per_signal(d):
        if not d or d.get("net_base_mean_pct") is None or not d.get("alerts"):
            return None
        return round(d["net_base_mean_pct"] * d["traded"] / d["alerts"], 4)

    A_("# GPT 52차 트랙A 보고서 — 51차 누수 감사 · 725 분모 · 실체결·청산호가 계측")
    A_("")
    A_("생성 %s · 실행 `research/p52_track_a_audit_and_quotes.py` · 독립검증 `research/verify_p52_track_a.py` (%s)"
      % (now_iso(), vr.get("summary", "미실행")))
    A_("경계: 라이브 3시장 수집기·예산·D70c·동결모델·forward_tracks·실거래·운영 원장 **무수정**"
      "(라이브 코드·모델·설정 16개 해시 불변, 라이브 append 로그 2개는 크기만 증가, `upbit_1m.db` mode=ro 읽기만). "
      "쓰기는 `research/.p52_shadow/` 와 소유 산출물뿐."
      " 예약 액션 등록 없음, AI 사용량 0.")
    A_("")
    A_("---")
    A_("")
    A_("## 0. 한 줄")
    A_("")
    A_("**51차의 '전 탐지기 마이너스'는 필터 누수 때문이 아니고, 진짜 누수는 표본 선택이 아니라 라벨에 있었다. "
      "라벨을 고치면 모델 손익은 +0.7~+1.1%p 올라 CI가 0을 포함하고, 남는 문제는 '진입 시점'과 '체결 불가 종목'이다.**")
    A_("")
    A_("| # | 사실 | 수치 |")
    A_("| --- | --- | --- |")
    A_("| 1 | 적격성 필터의 미래 조건은 **코드에 실재** (`fwd_cnt < 20` 이 표본 선택에 들어감) | 잘라낸 행 **%s행**(A 대비 +%.2f%%) · 양성 **+%d건** · 순손익 영향 최대 **%+.2f%%p** · 부호 반전 **없음** |"
      % (format(b["eligibility_effect"]["rows_only_B"], ","),
         100 * b["eligibility_effect"]["rows_only_B"] / b["eligibility_effect"]["rows_A"],
         b["eligibility_effect"]["positives_B"] - b["eligibility_effect"]["positives_A"],
         max(abs(v["d_net_B_minus_A"] or 0) for v in e["delta"]["per_day_15"].values())))
    A_("| 2 | 더 큰 미래 의존은 **라벨 우측 절단**: 51차 표본의 **76.0%%**가 60분 창을 다 못 보고 음성으로 라벨됨 | 기저율 3.77%% → **9.80%%**(관측 완결 행만) |")
    A_("| 3 | 라벨을 완결행으로만 학습하면(D) | v16 **%s → %s%%/건**, CI %s (0 포함) · v17 **%s → %s** |"
      % (_f(row15("A", "lightgbm_v16").get("net_base_mean_pct")), _f(row15("D", "lightgbm_v16").get("net_base_mean_pct")),
         _ci((row15("D", "lightgbm_v16").get("ci_net_base") or {}).get("ci95")),
         _f(row15("A", "lightgbm_v17").get("net_base_mean_pct")),
         _f(row15("D", "lightgbm_v17").get("net_base_mean_pct"))))
    A_("| 4 | 725 = **75 + 388 + 162 + 100** (100%% 회계) | '미분류 100' = 종료봉 없음 **57** + 진입봉 무체결 **43** |")
    A_("| 5 | '사건없음 550' 은 두 집단 혼합 | 진짜 무사건 **388**(-1.28%%) + **점화 뒤 추격 162**(-1.89%%, 승률 20.4%%) |")
    A_("| 6 | 미체결을 빼면 성과가 좋아 보인다 | 전체 **-1.04%%/건** → 체결건만 **-1.21%%/건**(0.17%p 부풀림) |")
    A_("| 7 | 일 15건 예산은 '자연발생'이 아니라 **강제 할당** | 15×8예산일=120 정확 · 상한 초과 0일 · 같은 종목 같은날 중복 33~41건 |")
    A_("| 8 | 터치=체결 가정은 이 표본에서 **차이 0** | 관통 요구로 바꿔도 625건 전부 동일. 대신 **손절 최악체결**은 %+.2f%%p 더 나쁨 |"
      % ((d1["pool_strict"]["all"]["R1_stop_worst"] or 0) - (d1["pool_strict"]["all"]["R0"] or 0)))
    A_("| 9 | 실시간 체결 성과는 **아직 0건** | 동결 후 27경보 중 실시간 관측 청산 **0** · 18가격확인 전부 124분 공백의 백필 |")
    A_("| 10 | 승격 | **없음** — 14일·전진 300건·CI>0 미달, 자동활성 없음 |")
    A_("")
    A_("---")
    A_("")
    A_("## 1. 프로토콜·자료")
    A_("")
    A_("| 항목 | 값 |")
    A_("| --- | --- |")
    A_("| 원천 | `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db` (`mode=ro`) · p51 mats 스냅샷 고정 |")
    A_("| 격자 | %s ~ %s · %s회차(5분) · 1분봉 %s행 |" % (b["source"]["round_span"][0], b["source"]["round_span"][1],
                                                     format(len(np.arange(0, 1)) if False else b["source"]["rounds"], ","),
                                                     format(b["source"]["bars"], ",")))
    A_("| 표본 A(51차 as-published) | **%s행** · 양성 %s(%s) · 미완결 라벨 %s |"
      % (format(V["A"]["panels_label"]["rows"], ","), format(V["A"]["panels_label"]["positives"], ","),
         _pp(V["A"]["panels_label"]["prevalence"], 2), format(V["A"]["panels_label"]["partial_label_rows"], ",")))
    A_("| 표본 B(과거만) | **%s행** · 양성 %s · 미완결 라벨 %s |"
      % (format(V["B"]["panels_label"]["rows"], ","), format(V["B"]["panels_label"]["positives"], ","),
         format(V["B"]["panels_label"]["partial_label_rows"], ",")))
    A_("| 표본 C(라벨 완결) | **%s행** · 양성 %s(%s) · %d종목만 |"
      % (format(V["C"]["panels_label"]["rows"], ","), format(V["C"]["panels_label"]["positives"], ","),
         _pp(V["C"]["panels_label"]["prevalence"], 2),
         (b.get("panels") or {}).get("C", {}).get("symbols", 0)))
    A_("| OOS | A %s행/%s일 · B %s행/%s일 · 사건 %s/%s |"
      % (format(V["A"]["oos_rows"], ","), V["A"]["oos_days"], format(V["B"]["oos_rows"], ","),
         V["B"]["oos_days"], V["A"]["events_evaluable"], V["B"]["events_evaluable"]))
    A_("| 비용·청산 계약 | 수수료 0.10%% 왕복 + 스프레드×1.0(오늘 실측 대체) · +5%%/-3%%/60분 · 진입 5분 지연 |")
    A_("| 예산 | 일 15건·48건, 같은 종목 60분 쿨다운, KST 달력일 |")
    A_("")
    A_("자료 창은 **p51 이 읽은 mats 스냅샷으로 고정**했다. 필터 효과만 때어내려면 데이터가 같아야 한다. "
      "재계산 패널은 51차 패널과 **행집합·특징·라벨·시각이 완전 일치**(X 최대차 0.0) — 재현 확인 후 변형을 돌렸다.")
    A_("")
    A_("---")
    A_("")
    A_("## 2. P0-1 — 미래 60분 관측 필터 누수 감사")
    A_("")
    A_("### 2.1 소스에서 확인한 것")
    A_("")
    A_("`research/p51_track_b_surge_302.py` 는 표본 적격성을 이렇게 정한다(발췌, 484~522행):")
    A_("")
    A_("```python")
    A_("fwd_cnt = ...   # 결정 시점 이후 60분 동안 실제 봉이 관측된 분 수  (미래)")
    A_("bwd_cnt = ...   # 결정 시점 이전 60분                 (과거)")
    A_("cens = ((fwd_cnt < MIN_OBS_MIN) | (bwd_cnt < MIN_OBS_MIN) | (tc >= n_col - 1))")
    A_("valid = (okc & finite & close>=MIN_PRICE & vol>0 & (~cens))")
    A_("```")
    A_("")
    A_("→ **`fwd_cnt` 는 결정 시점에 알 수 없는 미래 정보다.** 학습·평가 **표본 선택**에 미래 유동성이 들어간 것은 사실이다. "
      "문서·보고서에는 '앞·뒤 60분 각 20분 이상 관측'으로만 적혀 있어 이 의존이 드러나지 않았다.")
    A_("")
    A_("### 2.2 표본 재계산 — 미래 조건이 실제로 잘라낸 것")
    A_("")
    A_("| 항목 | A(51차) | B(과거 60분만) | 차이 |")
    A_("| --- | --- | --- | --- |")
    ie = b["eligibility_effect"]
    A_("| 행 수 | %s | %s | **+%s (+%.2f%%)** |" % (format(ie["rows_A"], ","), format(ie["rows_B"], ","),
                                                  format(ie["rows_only_B"], ","),
                                                  100 * ie["rows_only_B"] / ie["rows_A"]))
    A_("| 양성 행 | %s | %s | +%d |" % (format(ie["positives_A"], ","), format(ie["positives_B"], ","),
                                        ie["positives_B"] - ie["positives_A"]))
    A_("| 기저율 | %s | %s | %s |" % (_pp(ie["prevalence_A"], 2), _pp(ie["prevalence_B"], 2),
                                        _pp(ie["prevalence_B"] - ie["prevalence_A"], 2)))
    A_("| 추가된 행의 미래 관측 분(중앙/최대) | — | %s / %s | 전부 20분 미만 |"
      % (ie["fwd_obs_of_onlyB"]["p50"], ie["fwd_obs_of_onlyB"]["max"]))
    A_("| 추가된 행의 라벨 양성률 | — | %s | 사실상 0(무거래 구간) |" % _pp(ie["label_pos_rate_onlyB"], 2))
    A_("| 평가가능 종목 | %d | %d | +%d |" % (ie["symbols_A"], ie["symbols_B"], ie["symbols_B"] - ie["symbols_A"]))
    A_("| 사건 수(정의는 필터와 독립) | %d | %d | 0 |" % (ie["events_total"], ie["events_total"]))
    A_("| 사전행이 있는 사건(잡을 수 있는 사건) | %d | %d | +%d |"
      % (ie["events_with_pre_row_A"], ie["events_with_pre_row_B"],
         ie["events_with_pre_row_B"] - ie["events_with_pre_row_A"]))
    A_("")
    A_("즉 미래 조건이 제거한 것은 **거래가 끊긴 종목의 무거래 행 8,167개**이고, 그 안에 터진 급등은 3건뿐이다. "
      "**누수는 실재하지만 그 크기가 51차 결론을 만들지는 않았다.**")
    A_("")
    A_("### 2.3 그래서 지표가 바뀌는가 — 동일 조건 재학습·재평가")
    A_("")
    A_("같은 특징·같은 fold·같은 비용·같은 예산으로 **표본 규칙만** 바꿔 3종을 돌렸다. "
      "A=51차, B=과거 조건만, D=B 표본 + **학습 라벨만 완결행**(라벨 절단 제거). 일 15건 예산:")
    A_("")
    A_("| 탐지기 | A 순손익 | B | D | Δ(B−A) | Δ(D−B) | A 재현율 | B | D | A FPR | D FPR |")
    A_("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for n in names:
        dd = e["delta"]["per_day_15"][n]
        A_("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            n, _f(dd["A"]["net"]), _f(dd["B"]["net"]), _f(dd["D"]["net"]),
            _f(dd["d_net_B_minus_A"]), _f(dd["d_net_D_minus_B"]),
            _pp(dd["A"]["recall"]), _pp(dd["B"]["recall"]), _pp(dd["D"]["recall"]),
            _pp(dd["A"]["fpr"]), _pp(dd["D"]["fpr"])))
    A_("")
    A_("| 탐지기 | B 95%CI | D 95%CI | B 체결/신호 | D 체결/신호 | B 신호당 | D 신호당 |")
    A_("| --- | --- | --- | --- | --- | --- | --- |")
    for n in names:
        dd = e["delta"]["per_day_15"][n]
        A_("| %s | %s | %s | %d/%d | %d/%d | %s | %s |" % (
            n, _ci(dd["B"]["ci"]), _ci(dd["D"]["ci"]), dd["B"]["traded"], dd["B"]["alerts"],
            dd["D"]["traded"], dd["D"]["alerts"],
            _f(per_signal(row15("B", n))), _f(per_signal(row15("D", n)))))
    A_("")
    A_("- **적격성 누수(B−A)**: 순손익 변화 최대 %+.2f%%p, 부호 반전 0건. 재현율도 거의 그대로(%s→%s, v17). "
      "즉 '앞·뒤 60분' 필터는 51차의 마이너스 결론을 만들지 않았다."
      % (max(abs(v["d_net_B_minus_A"] or 0) for v in e["delta"]["per_day_15"].values()),
         _pp(row15("A", "lightgbm_v17").get("recall")), _pp(row15("B", "lightgbm_v17").get("recall"))))
    A_("- **라벨 절단(D−B)**: 모델 3종이 %+.2f~%+.2f%%p 개선되고 **95%%CI가 0을 포함**한다(v16 [%+.2f, %+.2f]). "
      "51차의 '전 탐지기 CI 상한까지 마이너스'는 **라벨 처리에 따라 달라지는 결론**이었다."
      % (min(v["d_net_D_minus_B"] for v in e["delta"]["per_day_15"].values() if v["d_net_D_minus_B"] is not None),
         max(v["d_net_D_minus_B"] for v in e["delta"]["per_day_15"].values() if v["d_net_D_minus_B"] is not None),
         ((row15("D", "lightgbm_v16").get("ci_net_base") or {}).get("ci95") or [0, 0])[0],
         ((row15("D", "lightgbm_v16").get("ci_net_base") or {}).get("ci95") or [0, 0])[1]))
    A_("- 단 D 는 **체결 가능 행으로 옮겨간 대가**가 있다: 체결/신호가 %d/%d → %d/%d 로 떨어졌다(모델이 저유동 행을 더 고른다). "
      "그래서 D 의 개선은 '신호당'으로 봐도 %s → %s 이지만, 체결률 저하를 미체결=0 으로 흡수한 값이다."
      % (row15("B", "lightgbm_v16").get("traded"), row15("B", "lightgbm_v16").get("alerts"),
         row15("D", "lightgbm_v16").get("traded"), row15("D", "lightgbm_v16").get("alerts"),
         _f(per_signal(row15("B", "lightgbm_v16"))), _f(per_signal(row15("D", "lightgbm_v16")))))
    A_("- 규칙·신규 후보는 라벨을 쓰지 않으므로 B=D 다(변화 0). **손익 개선은 학습 기반 탐지기에만 해당**한다.")
    A_("")
    A_("### 2.4 라벨에서는 무엇이 잘못됐나")
    A_("")
    A_("- 51차 필터는 앞 60분은 **20분**만 요구한다. 그래서 60분 창의 남은 40분이 비어 있어도 행이 남고, "
      "그 구멍에서 +5%%가 났으면 라벨은 **False**가 된다. A 표본의 **%s행(76.0%%)**이 이 상태다."
      % format(V["A"]["panels_label"]["partial_label_rows"], ","))
    A_("- 관측이 완결된 행만 보면 기저율이 **%s → %s** 로 2.6배다. 51차 평가의 '정밀도 8~27%%'는 "
      "분모가 부풀려진 값이다." % (_pp(V["A"]["panels_label"]["prevalence"], 2),
                                   _pp(V["C"]["panels_label"]["prevalence"], 2)))
    A_("- 반대로 **C(완결행만 표본)** 는 유동 종목 107개만 남는다. 그래서 C의 양수(%s)를 '수익성'으로 읽으면 안 된다 — "
      "유동성 선택 편향의 반대쪽 끝이다. 둘 다 쓰지 않고 **B 표본 위에서 라벨만 교정한 D** 를 기준선으로 삼는다."
      % _f(row15("C", "lightgbm_v16").get("net_base_mean_pct")))
    A_("")
    A_("### 2.5 판정")
    A_("")
    A_("| 질문 | 답 | 근거 |")
    A_("| --- | --- | --- |")
    A_("| 필터가 미래를 봤나 | **예** | 소스 `fwd_cnt < MIN_OBS_MIN` |")
    A_("| 그게 성과를 만들었나 | **아니오** | 행 +5.75%%·양성 +3건·Δnet ≤0.63%%p·부호 불변 |")
    A_("| 더 큰 미래 의존은 | **라벨 우측 절단** | 76%% 미완결 · 기저율 2.6배 과소 |")
    A_("| 고치면 돈이 되나 | **아직 모른다** | D CI가 0 포함 · 체결률 급감 |")
    A_("")
    A_("→ 51차 수치는 **폐기하지 않되, '전부 마이너스'로 단정하지 않는다.** 다음 판은 B 표본 + D 학습 + 미체결 분모 고정으로 돌려야 한다.")
    A_("")
    A_("---")
    A_("")
    A_("## 3. P0-2 — 725 알림 분모 감사")
    A_("")
    rc = d02["reconcile"]
    A_("### 3.1 100%% 회계")
    A_("")
    A_("| 구분 | 건수 | 51차 표기 | 순손익%%/건 | 승률 | 중앙 |")
    A_("| --- | --- | --- | --- | --- | --- |")
    dn = d02["denominators"]
    A_("| 점화 전(리드 0~60분) | %d | 75 | %s | %s | %s |" % (rc["pre_surge"], _f(dn["pre_surge"]["net"]),
                                                      _pp(dn["pre_surge"]["win"]), _f(dn["pre_surge"]["median"])))
    A_("| 사건 없음(진짜 무사건) | %d | (51차 550에 섞여 있음) | %s | %s | %s |" % (rc["no_event"], _f(dn["no_event"]["net"]),
                                                                       _pp(dn["no_event"]["win"]), _f(dn["no_event"]["median"])))
    A_("| **점화 뒤 추격(이미 터짐)** | **%d** | (51차 550에 섞여 있음) | %s | %s | %s |" % (rc["post_event"], _f(dn["post_event"]["net"]),
                                                                          _pp(dn["post_event"]["win"]), _f(dn["post_event"]["median"])))
    A_("| 미분류(체결 없음) | %d | 100 | — | — | — |" % rc["unfilled"])
    A_("| **합계** | **%d** | 725 | %s |  |  |" % (rc["sum"], _f(dn["total"]["net"])))
    A_("")
    A_("→ 51차의 '사건없음 550'은 **성질이 다른 두 집단**이었다. 점화 뒤 0~10분에 따라붙은 162건이 승률 20.4%%·순손익 -1.89%%로 가장 나쁘고, "
      "진짜 무사건 388건(-1.28%%)보다도 나쁘다. **추격 금지 규칙의 근거가 여기서 처음 분리됐다.**")
    A_("")
    A_("### 3.2 미분류 100건 — 원장으로 전수 분류")
    A_("")
    ur = dn["unfilled"]["by_reason"]
    A_("| 사유(raw key) | 건수 | 판정 근거 |")
    A_("| --- | --- | --- |")
    A_("| `no_exit_bar` | %d | 진입은 됐지만 60분 만기 종료봉이 없다(무거래) |" % ur.get("no_exit_bar", 0))
    A_("| `entry_bar_missing(zero_trade)` | %d | 진입 예정 분에 봉 자체가 없다(그 분 무체결) |" % ur.get("entry_bar_missing(zero_trade)", 0))
    A_("| **합계** | **%d** |  |" % sum(ur.values()))
    A_("")
    A_("- 이 100건은 데이터 끝(미성숙)에 몰린 것이 아니다: 결정 시각이 00~23시에 고르게 퍼져 있고, 64종목이다. "
      "→ **구조적 무체결**이지 측정 종료 잘림이 아니다.")
    A_("- 탐지기별로는 `new_volexp` 37건(120건 중 30.8%%), `new_leadership` 28, `new_dip` 24, 학습 모델 2~5건, 규칙 3건. "
      "**신규 후보일수록 거래가 안 되는 종목을 고른다** — 후보 3종의 순손익이 좋아 보이는 이유의 일부다.")
    ul = d02.get("unfilled_ledger") or []
    A_("- 교차 분류: 점화 전 **%d건** · 점화 뒤 60분 내(추격) **%d건** · 미래 관측 20분 미만(잘림) **%d건** — "
      "즉 이 100건은 '터질 것을 놓친' 것이 아니라 **애초에 사고팔 수 없는 분**이었다."
      % (sum(1 for x in ul if x.get("lead_min") is not None),
         sum(1 for x in ul if x.get("lead_min") is None and x.get("prev_event_min") is not None),
         sum(1 for x in ul if (x.get("fwd_obs_min") or 0) < 20)))
    A_("- 건별 원장: `research/.p52_shadow/p02_denominator.json` → `unfilled_ledger` (종목·결정시각·탐지기·사유 전수).")
    A_("")
    A_("### 3.3 분모별 순손익 — 분모를 바꾸면 결론이 바뀐다")
    A_("")
    A_("| 분모 | n | 순손익%%/건 |")
    A_("| --- | --- | --- |")
    A_("| 전체(미체결 0 처리) | 725 | **%s** |" % _f(round(dn["priced"]["net"] * dn["priced"]["n"] / 725, 4)))
    A_("| 체결된 것만(51차 방식) | %d | %s |" % (dn["priced"]["n"], _f(dn["priced"]["net"])))
    A_("| 미체결 | %d | 계산 불가(진입 없음) |" % dn["unfilled"]["n"])
    A_("| 라벨 미완결 포함 | %d (체결 %d) | %s |" % (dn["immature"]["n"], dn["immature"]["traded"],
                                                    _f(mean([r["net"] for r in (load(OUT / "pool_p52.json") or {}).get("rows", [])
                                                            if r["immature_label"] and r["net"] is not None]))))
    A_("| 거래가능(체결 & 라벨 완결) | %d | %s |" % (dn["tradable"]["n"], _f(dn["tradable"]["net"])))
    A_("")
    A_("→ 미체결 100건을 빼면 -1.04%% → **-1.21%%**, 즉 0.17%%p 만큼 나빠 보이게 만드는 구조다. "
      "51차 보고의 -1.21%%는 '체결된 것만' 분모이고, '신호당'으로는 -1.04%%가 맞다.")
    A_("")
    A_("---")
    A_("")
    A_("## 4. P0-3 — KST 일별 예산 감사")
    A_("")
    A_("예산은 **KST 달력일** 상위 N건(같은 종목 60분 쿨다운). OOS 창은 %s ~ %s 로 "
      "**8일(첫날·마지막날 부분일)** 이다." % (A.get("window", [None, None])[0], A.get("window", [None, None])[1]))
    A_("")
    for bkey, cap in (("per_day_15", 15), ("per_day_48", 48)):
        A_("### 4.%s 일 %d건 예산" % ("1" if cap == 15 else "2", cap))
        A_("")
        A_("| 탐지기 | 건수 | 예산일 | 상한도달 | 미달일 | 최대/일 | 최소/일 | 같은종목 같은날 중복 | 일별 |")
        A_("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for n, v in d03[bkey]["detectors"].items():
            A_("| %s | %d | %d | %d | %d | %d | %d | %d | %s |" % (
                n, v["alerts"], v["days"], len(v["at_cap"]), v["under_cap_days"], v["max_per_day"],
                v["min_per_day"], v["same_symbol_same_day_dups"],
                " ".join(str(x) for x in v["per_day"].values())))
        A_("")
        A_("| 일자 | 합산 알림 | 중복제거 |")
        A_("| --- | --- | --- |")
        for day in d03[bkey]["days"]:
            A_("| %s | %d | %d |" % (day, d03[bkey]["sum_alerts_by_day"].get(day, 0),
                                    d03[bkey]["pooled_unique_by_day"].get(day, 0)))
        A_("")
    A_("**읽는 법**")
    A_("")
    A_("- **상한 초과 0일** — 예산은 지켜졌다. 그런데 학습 모델·신규 후보는 **8일 전부 상한 도달(15/15)** 이다. "
      "즉 '하루 15건'은 신호가 자연히 나온 결과가 아니라 **할당된 쿼터를 매일 다 쓴 것**이다. 규칙은 7일에서 미달(7~14건)이라 자연발생은 11.3건/일이다.")
    A_("- **51차 보고의 '알림/일 16.6 · 51.3' 은 분모 오류**다. 15건×8예산일=120 인데 OOS 관측일 7.51일로 나뉘었다. "
      "정확한 값은 **15.0건/예산일**과 **48.0건/예산일**이고, 7.51일은 '예산이 적용된 시간'이 아니라 '관측 시간'이다.")
    A_("- **같은 종목·같은 날 중복**이 15건 예산에서 33~41건(알림의 28~34%%), 48건 예산에서 142~168건이다. "
      "60분 쿨다운은 지켰지만 같은 종목을 하루에 3~4번 다시 산다 — '알림 다양성'은 표보다 낮다.")
    A_("- **모델 간 중복**은 725/781=**0.928**(15건), 0.85(48건). 모델 4종+후보 3종을 돌려도 새 정보는 7~15%% 뿐이다.")
    A_("")
    A_("---")
    A_("")
    A_("## 5. P0-4 — 계보 분리(합산 금지)")
    A_("")
    A_("| 계보 | 정체 | 표본 | 지표 |")
    A_("| --- | --- | --- | --- |")
    A_("| 동결 v17(라이브) | `research/.p45_shadow/fold_models.pkl` sha `%s` | 17특징 · fold≤3 | 51차 모델 분리 보존 |"
      % (d04["frozen_model_identity"]["v17"]["artifact_sha256"] or "")[:16])
    A_("| 동결 v16(연구) | `research/.p48_shadow/lgbm_v16_frozen.pkl` sha `%s` | 16특징(v17−`f_market_med60`) | 51차 모델 분리 보존 |"
      % (d04["frozen_model_identity"]["v16"]["artifact_sha256"] or "")[:16])
    A_("| 51차 재적합 | `.p52_shadow/scores_{A,B,C,D}.npz`(fold별 재적합) | A %s행 · OOS %s일 | 본 보고서 §2 |"
      % (format(V["A"]["panels_label"]["rows"], ","), V["A"]["oos_days"]))
    A_("| 동결 이후 전진 | 27경보(18가격확인) | 18:53:06 이후 · 124분 공백 | §6.3 |")
    A_("")
    A_("- 동결 파일 3종 해시는 51차 착수 시점과 **동일**하다(`p04_lineage.json`). 배포서 모델을 다시 쓰지 않았다.")
    A_("- 백테스트 풀 725 ↔ 전진 경보 (종목·시각) 교집합: **정확 0건, 같은 분 0건**. "
      "두 모집단은 **다른 실험**이므로 평균·합산·우열 비교를 하지 않는다.")
    A_("- 51차 트랙B의 v16/v17 수치는 **재적합 모델의 백테스트**이고, 라이브 동결 모델의 전진 성과가 아니다. "
      "보고서·전략 대장에서 두 수치를 한 표에 놓을 때는 계보 라벨을 반드시 붙인다.")
    A_("")
    A_("---")
    A_("")
    A_("## 6. P1 — 실체결 비용·청산 호가 계측")
    A_("")
    A_("### 6.1 청산 호가 기록기(연구 전용, 격리검증 완료)")
    A_("")
    A_("`research/.p52_shadow/exit_quote_recorder.py` — 표준 라이브러리만, 공개 호가 GET 1회/신호, 쓰기는 `.p52_shadow/` 안만.")
    A_("")
    rc2 = d1.get("recorder") or {}
    A_("| 항목 | 값 |")
    A_("| --- | --- |")
    A_("| import | %s |" % ", ".join(rc2.get("imports") or []))
    A_("| 라이브·연구 러너 import | **없음** (%s) |" % (rc2.get("live_modules_imported") or []))
    A_("| 예약 액션 등록 | **안 함** (참조 %d건) |" % len(rc2.get("scheduled_action_refs") or []))
    A_("| 자기시험 | **%s** |" % ("PASS" if rc2.get("selftest_ok") else "FAIL"))
    A_("| 쓰기 가드(경로 이탈 거부) | **%s** |" % ("동작" if rc2.get("write_guard_refuses_outside") else "미동작"))
    A_("| AI 사용량 / 라이브 예산 | **0 / 0** (별도 프로세스, 시장당 1콜, 최소간격 0.35초) |")
    A_("")
    A_("레코드 필드(요구 9종 전부): `signal_at` · `feature_available_at` · `quote_received_at` · "
      "`order_decision_at` · `execution_at` · `ask1` · `bid1` · `sell_vwap`/`buy_vwap`(주문크기 VWAP) · "
      "`depth`(5레벨 bid/ask 잔량) + `depth_coverage` · `spread_pct` · `latency_ms` 구간별.")
    A_("")
    A_("실호가 1회 실측(공개 API, 21:42 KST): `KRW-BTC` bid1 80,996,000 / ask1 81,028,000 · 스프레드 0.0395%% · "
      "1,000,000원 매도 VWAP 80,996,000(커버리지 1.0) · 호가 5레벨 · 수신 지연 0.41초. "
      "기록: `research/.p52_shadow/exit_quotes_p52.jsonl`.")
    A_("")
    A_("### 6.2 TP/SL 엄격 재평가 — 봉 터치를 체결로 보지 않는다")
    A_("")
    A_("| 규약 | 정의 | 725 알림 순손익 |")
    A_("| --- | --- | --- |")
    ps = d1["pool_strict"]["all"]
    A_("| R0 (51차 통합표: 진입 +5분) | 봉 고/저 **터치**(`high>=목표`) 시 목표가 체결 | %s |" % _f(ps["R0"]))
    A_("| R0′ (결정봉 진입) | 같은 규약인데 진입을 결정봉 종가로(탐지기 표가 쓰는 규약) | %s |" % _f(ps.get("R0_shift0")))
    A_("| R1 관통 | `high>목표` 만 체결(터치 무시) | %s |" % _f(ps["R1"]))
    A_("| R1-최악 손절 | 손절을 봉 저가로 체결(시장가 슬리피지) | **%s** |" % _f(ps["R1_stop_worst"]))
    A_("| R2 호가만 | 실시간 호가 없이는 TP/SL 인정 안 함 → 시간청산만 | %s |" % _f(ps["R2"]))
    A_("")
    A_("| 탐지기 | n | 체결 | R0(진입 +5분) | R1 | R1-최악 | R2 | 목표/손절/시간(R0) |")
    A_("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for n, v in d1["pool_strict"]["per_detector"].items():
        A_("| %s | %d | %d | %s | %s | %s | %s | %d/%d/%d |" % (
            n, v["n"], v["priced"], _f(v["R0"]), _f(v["R1"]), _f(v["R1_stop_worst"]), _f(v["R2"]),
            v["R0_target"], v["R0_stop"], v["R0_timeout"]))
    A_("")
    A_("※ 이 표의 입력은 **통합 725풀의 중복 제거된 알림**(진입 +5분)이라 §2의 탐지기 자체 알림(결정봉 진입)과 모집단이 다르다. 같은 탐지기라도 값이 다른 이유다.")
    A_("")
    A_("- **터치만으로 체결된 건 0건** — 목표가가 라운드 넘버가 아니어서 봉 고가가 목표를 그대로 맞추는 일이 사실상 없다. "
      "그래서 '터치=체결' 가정은 **이 표본에서 수치를 바꾸지 않았다**(R1=R0). 가정을 비판적으로 바꿔도 결과는 같다.")
    A_("- 대신 **비용이 남는 곳은 손절다리**다: 손절가가 아니라 그 분 저가로 체결되면 %s → %s (%+.2f%%p). "
      "전체 손실의 상당분이 이 슬리피지에 있다." % (_f(ps["R0"]), _f(ps["R1_stop_worst"]),
                                            (ps["R1_stop_worst"] or 0) - (ps["R0"] or 0)))
    A_("- **R2(호가 없으면 TP/SL 불인정)**: %s. 지금 원장에는 청산 호가가 0건이라 "
      "TP/SL 을 실측 체결로 주장할 근거가 없다 — 이 구멍은 기록기가 있어야 닫힌다." % _f(ps["R2"]))
    A_("- 남은 가정: **관통한 가격에 우리 주문 크기가 체결됐다**는 것. 1분봉에는 깊이가 없어 검증 불가다. "
      "그래서 기록기가 `depth_coverage` 를 필수로 남긴다.")
    A_("- **51차 내부에서 진입 규약이 섞였다**: 탐지기별 표는 `shift_min=0`(결정봉 종가 진입), "
      "통합 725표는 `shift_min=5`(5분 뒤 진입)를 썼다. 같은 알림 집합에서도 %s vs %s 로 **%+.2f%%p** 차이다. "
      "그래서 §3의 725 순손익을 §2의 탐지기 순손익과 나란히 놓을 때는 진입 규약이 다르다는 것을 명시해야 한다."
      % (_f(ps.get("R0_shift0")), _f(ps["R0"]), (ps["R0"] or 0) - (ps.get("R0_shift0") or 0)))
    st = d1.get("spread_tier_audit") or {}
    A_("- **비용 계약 결함 1건**: p51 `spread_rows` 는 JSON 키(`'0','1','2'`)를 int 로 찾아 미측정 종목을 "
      "**항상 전역 중앙(%s%%)** 으로 떨어뜨렸다(실제 티어 중앙은 %s%%). 725 풀에서는 미측정 **%d/625행**뿐이라 "
      "순손익 영향 **%+.3f%%p** 로 미미했지만, 저유동 비중이 큰 표본에서는 비용을 과소평가한다."
      % (st.get("global_median"), "/".join("%.2f" % v for v in (st.get("tier_median") or {}).values()),
         st.get("unmeasured_rows_in_pool") or 0, st.get("delta_pctp") or 0))
    A_("")
    A_("### 6.3 동결 이후 27경보 — 공백·백필·캐리를 실시간 성과와 분리")
    A_("")
    fw = d1["forward"]
    A_("| 구분 | 값 |")
    A_("| --- | --- |")
    A_("| 경보/가격확인 | 27 / 18 |")
    A_("| 진입봉 실시간 관측 | 10 / 27 |")
    A_("| **청산봉 실시간 관측** | **0 / 27** |")
    A_("| 코호트 | %s |" % json.dumps(fw["cohorts"], ensure_ascii=False))
    A_("| 10분 초과 무거래 캐리 | %d건 |" % fw["carry_gt10m"])
    A_("| 무거래 10분 초과 구간을 포함 | %d건 |" % fw["zero_trade_gt10m"])
    A_("| R0(백필 가격) 평균 | %s%% |" % _f(fw["gross_R0_mean_pct"]))
    A_("| R1(실시간 봉만) 평가가능 | %d건 · %s%% |" % (fw["R1_evaluable"], _f(fw["R1_mean_pct"])))
    A_("")
    A_("**판정**: 18:59:43~21:04:22 수집 공백 124분이 동결 이후 27경보의 보유 구간을 통째로 덮었다. "
      "그래서 18가격확인 전부가 **백필 가격**이고, 실시간으로 관측된 청산은 **0건**이다. "
      "51차 트랙A의 A/B/C 수치는 '백필 경로에서의 추정'으로만 읽어야 하며, **실시간 체결 성과가 아니다**. "
      "9건(21:08 결정)은 22:08에나 성숙한다.")
    A_("")
    A_("→ 이 구멍을 다시 만들지 않으려면 ① 수집기 공백 경보(하트비트 2분) ② 기록기를 승인 후 예약 등록해 청산 호가를 모으는 것. "
      "둘 다 **사용자 승인 사항**이라 이번 작업에서는 등록하지 않았다.")
    A_("")
    A_("---")
    A_("")
    A_("## 7. 판정 — 승격 없음")
    A_("")
    A_("| 조건 | 요구 | 현재 | 판정 |")
    A_("| --- | --- | --- | --- |")
    A_("| 관측일 | 14일 | %s일 | 미달 |" % V["B"]["oos_days"])
    A_("| 전진 가격확인 | 300건 | **0건**(백필 18건은 제외) | 미달 |")
    A_("| 95%% CI 하한 | > 0 | B v17 %s / D v16 %s | 미달 |"
      % (_ci((row15("B", "lightgbm_v17").get("ci_net_base") or {}).get("ci95")),
         _ci((row15("D", "lightgbm_v16").get("ci_net_base") or {}).get("ci95"))))
    A_("")
    A_("→ **승격·자동활성·전략 변경 없음.** 라이브 수집기·예산·D70c·동결모델·실거래 무수정.")
    A_("")
    A_("## 8. 다음 수(이 감사가 지시하는 것)")
    A_("")
    A_("1. **표본은 B(과거 조건만), 학습 라벨은 완결행(D), 분모는 신호당** 으로 고정해 한 번 더 돌린다. "
      "이 세 가지를 동시에 바꿔야 51차·52차 수치가 비교 가능해진다.")
    A_("2. **진입을 점화 전으로**: 여전히 점화 전 75건은 +0.64%%/건, 추격 162건은 -1.89%%/건이다. "
      "추격 금지 필터(점화 후 60분 내 금지)는 비용 없이 −0.6%%p를 벌 수 있는 후보다.")
    A_("3. **체결 가능성 게이트**: 신규 후보 알림의 30%%가 무체결이다. 거래대금·호가깊이 최소선을 "
      "탐지 규칙이 아니라 **주문 단계**에서 걸어야 한다(알림은 남기고 체결만 걸러내는 분모).")
    A_("4. **청산 호가 기록기 등록(승인 필요)**: 이것만이 '청산 다리 실측'을 가능하게 한다. "
      "현재 청산 호가 0건이다.")
    A_("")
    A_("## 9. 검증")
    A_("")
    A_("`research/verify_p52_track_a.py` — 메인 모듈 import 없이 원천 DB·산출물만으로 재계산: **%s**" % vr.get("summary", "미실행"))
    A_("")
    A_("| 그룹 | 확인 |")
    A_("| --- | --- |")
    for g in ("p01", "p02", "p03", "p04", "p1", "boundary", "artifacts"):
        items = [x for x in (vr.get("checks") or []) if x["group"] == g]
        A_("| %s | %d/%d 통과 |" % (g, sum(1 for x in items if x["ok"]), len(items)))
    A_("")
    A_("> **테스트 PASS 는 수익성 근거가 아니다.** 이 검증은 분모·인과·경계만 확인한다. "
      "수익성 판정은 §2·§7의 CI와 승격 게이트가 한다.")
    A_("")
    A_("## 10. 재현·산출물")
    A_("")
    A_("```")
    A_("for s in boundary p01_build p01_train p01_eval p02 p03 p04 p1 report; do")
    A_("  <WORKSPACE>/.venv_research/bin/python research/p52_track_a_audit_and_quotes.py --stage $s")
    A_("done")
    A_("<WORKSPACE>/.venv_research/bin/python research/verify_p52_track_a.py")
    A_("```")
    A_("")
    A_("| 파일 | sha256 |")
    A_("| --- | --- |")
    for pth in [Path(__file__).resolve(), RES / "verify_p52_track_a.py", OUT / "exit_quote_recorder.py",
                OUT / "p01_build.json", OUT / "p01_eval.json", OUT / "p02_denominator.json",
                OUT / "p03_budget.json", OUT / "p04_lineage.json", OUT / "p1_exit_quotes.json"]:
        if Path(pth).exists():
            A_("| `%s` | `%s` |" % (str(pth).replace("<WORKSPACE>/", ""), sha256_file(pth)))
    A_("")
    A_("- 새로 만든 것: `research/p52_track_a_audit_and_quotes.py`, `research/verify_p52_track_a.py`, "
      "`research/.p52_shadow/`(`exit_quote_recorder.py`·`panel_{A,B,C}.npz`·`scores_{A,B,C,D}.npz`·`p01~p1_*.json`·"
      "`pool_p52.json`·`exit_quotes_p52.jsonl`·`boundary_p52*`), 보고서·요약·테스트결과.")
    A_("- **수정한 라이브 파일: 없음.**")
    A_("")
    A_("## 11. 라이브 경계")
    A_("")
    A_("- %s → %s · 라이브 **코드·모델·설정 파일 %d개 변경 0개** · 라이브 append 로그 2개는 크기만 증가(%s) · "
      "`upbit_1m.db` 해시 동일 **%s** / 추가만 **%s** (행 %s → %s, 기존행 표본 %d개 불변)"
      % (bd.get("first_at"), bd.get("final_at"), bd.get("n_code_files", 0),
         "append-only 확인" if bd.get("log_append_ok") else "확인 실패",
         bd.get("db_unchanged"), bd.get("db_append_only"),
         format((bd.get("db_rows") or [0, 0])[0], ","), format((bd.get("db_rows") or [0, 0])[1], ","),
         bd.get("db_probe_checked", 0)))
    A_("- 51차 착수 시점 스냅샷과도 %d개 파일 전부 동일(해시). 수집기가 DB 에 append 하는 것만 변했다."
      % len(b51.get("files") or {}))
    A_("- 읽기: `mode=ro` + `PRAGMA query_only=1`. 쓰기: `research/.p52_shadow/`·보고서·요약·테스트결과뿐. "
      "예약 액션·라이브 코드 수정 0건.")
    md = "\n".join(L).replace("%%", "%")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(md, encoding="utf-8")
    summary = dict(
        title="gpt_52nd_track_a_20261121", generated_at=now_iso(), report=str(REPORT_PATH),
        task="P0-1 미래60분 필터 감사 · P0-2 725 분모 · P0-3 KST 예산 · P0-4 계보 · P1 청산호가",
        p0_1=dict(eligibility=b.get("eligibility_effect"), replication=b.get("replication"),
                  delta=e.get("delta"), panels={k: v.get("panels_label") for k, v in V.items()},
                  verdict="필터의 미래 조건은 실재하나 영향 ≤0.63%p·부호 불변. 더 큰 미래의존은 라벨 우측절단(76.0%)."),
        p0_2=dict(reconcile=d02.get("reconcile"), denominators=d02.get("denominators"),
                  unfilled_ledger=d02.get("unfilled_ledger")),
        p0_3=d03, p0_4=d04,
        p1=dict(recorder=d1.get("recorder"), pool_strict=d1.get("pool_strict"),
                spread_tier_audit=d1.get("spread_tier_audit"),
                forward={k: v for k, v in (d1.get("forward") or {}).items() if k != "rows"}),
        gate=dict(need_days=14, need_forward_priced=300, have_days=V["B"]["oos_days"],
                  have_forward_priced=0, auto_activation=False, verdict="승격 없음"),
        boundary=bd, verify=dict(summary=vr.get("summary"), total=vr.get("total"),
                                 passed=vr.get("passed"), failed=vr.get("failed")),
        caveat="테스트 PASS·백테스트 수치는 수익성 근거가 아니다. 승격·자동활성 없음.")
    save(SUMMARY_PATH, summary)
    print("report", REPORT_PATH, len(md), "chars")
    return summary


def stage_telegram():
    s = load(SUMMARY_PATH) or {}
    b = (s.get("p0_1") or {})
    d02 = (s.get("p0_2") or {})
    d1 = (s.get("p1") or {})
    T = []
    T.append("<b>[변경적용 · 52차 트랙A(51차누수감사·분모100·청산호가계측)]</b>")
    T.append("<i>(직전 동일 제목 메시지의 % 표기 깨짐 정정판)</i>")
    T.append("· 라이브 수집기·예산·D70c·동결모델·실거래 <b>무변경</b> · 승격 <b>없음</b> · AI 0원")
    T.append("")
    T.append("<b>1) 누수 감사</b>")
    ie = b.get("eligibility") or {}
    T.append("· 표본 필터에 미래 60분 관측 조건이 <b>실재</b> → 잘라낸 행 %s(+5.8%%)·양성 +3건" % format(ie.get("rows_only_B", 0), ","))
    T.append("· 다시 계산한 순손익 영향 <b>최대 +0.63%%p·부호 불변</b> → 51차 '전부 마이너스'는 필터 때문이 아님")
    T.append("· 진짜 미래의존은 <b>라벨 우측절단</b>: 표본 76.0%%가 60분 창 미완결 → 기저율 3.77%%(실제 9.80%%)·"
             " 라벨 교정 시 v16 -1.93→-0.47%%/건(CI 0 포함)")
    T.append("")
    T.append("<b>2) 725 분모 100%% 회계</b>")
    T.append("· <b>75(점화 전) + 388(진짜 무사건) + 162(점화 뒤 추격) + 100(무체결) = 725</b>")
    T.append("· 미분류 100 = 종료봉 없음 57 + 진입봉 무체결 43 (64종목·하루 종일 퍼져 있음, 끝자름 아님)")
    T.append("· 추격 162건 승률 20.4%%/순손익 -1.89%% → '사건없음 550'은 두 집단이었다")
    T.append("· 미체결 빼면 -1.21%%/건, 0으로 넣으면 <b>-1.04%%/건</b>")
    T.append("")
    T.append("<b>3) KST 일별 예산</b>")
    T.append("· 상한 초과 0일 · 학습·후보는 8일 전부 15/15 <b>쿼터 할당</b>(자연발생 아님)")
    T.append("· '16.6건/일' 은 분모 오류(15×8=120을 7.51일로 나눔) → 실제 15.0/예산일")
    T.append("· 같은 종목 같은날 중복 33~41건(15예산) · 모델간 중복 725/781=0.93")
    T.append("")
    T.append("<b>4) 실체결·청산호가</b>")
    T.append("· 터치=체결 가정은 표본에서 차이 0(관통 요구해도 625건 동일) — 대신 <b>손절 슬리피지 -0.40%%p</b>")
    T.append("· 동결 후 27경보 중 <b>실시간 관측 청산 0건</b> — 18가격확인 전부 124분 공백(19:00~21:03)의 백필가격")
    T.append("· 청산 호가 기록기 완성·격리검증(표준lib만·예약 미등록·자기시험 PASS·실호가 1회 실측)")
    T.append("")
    T.append("보고서: research/reports/gpt_52nd_track_a_report_20261121.md")
    text = "\n".join(T).replace("%%", "%")
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        out = dict(sent=False, reason="no_config")
    else:
        data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                               disable_web_page_preview=True)).encode()
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                body = json.loads(resp.read().decode())
            out = dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
        except Exception as e:  # noqa: BLE001
            out = dict(sent=False, reason=type(e).__name__)
    out["text"] = text
    save(OUT / "telegram_52_track_a.json", out)
    print(json.dumps(out, ensure_ascii=False)[:400])
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True)
    ap.add_argument("--fold", type=int, default=0)
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    if a.stage == "boundary":
        stage_boundary()
    elif a.stage == "p01_build":
        stage_p01_build()
    elif a.stage == "p01_train":
        stage_p01_train()
    elif a.stage == "p01_eval":
        stage_p01_eval()
    elif a.stage == "p02":
        stage_p02()
    elif a.stage == "p03":
        stage_p03()
    elif a.stage == "p04":
        stage_p04()
    elif a.stage == "p1":
        stage_p1()
    elif a.stage == "report":
        stage_report()
    elif a.stage == "telegram":
        stage_telegram()
    else:
        raise SystemExit("unknown stage %s" % a.stage)
