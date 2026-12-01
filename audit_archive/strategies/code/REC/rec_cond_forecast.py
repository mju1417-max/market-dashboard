#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/rec_cond_forecast.py — `[급등 전조 · 미검증 참고]` 본문의 **종목별·조건별** 예측치.

문제(2026-11-29)
  `build_precursor_message` 는 `예상 상승폭`=전략 전체 청산 MFE 중앙값, `상승 예측 확률`=전략 전체
  전진 승률, `현재 검증 성적`=전략 전체 통계만 찍었다. 그래서 서로 다른 조건의 종목
  (`KRW-O` 60분거래대금 29.9억 vs `KRW-WIF` 0.37억)도 **숫자가 완전히 같았다**.

이 모듈이 하는 일
  같은 전략의 **과거 전진 청산 원장**(실제 체결 완료 = `pnl_pct` 가 있는 청산 건, `no_fill` 제외)에서
  현재 신호의 조건과 같은 버킷의 표본만 골라 그 버킷의 통계를 낸다. 판단 시점(`before_epoch`) 이전에
  **청산이 끝난** 표본만 쓴다(미래 정보 금지).

계층적 버킷(표본 부족 시 한 단계씩 넓힌다 — 최소 n >= 20)
  1) 3조건: 거래대금 구간(저/중/고) × 60분 눌림(얕음/깊음) × 당일 위치(바닥/중간)
  2) 2조건: 거래대금 × 60분 눌림  →  거래대금 × 당일 위치
  3) 1조건: 거래대금  →  60분 눌림
  4) fallback: 전략 전체 (위 단계가 모두 n < 20 일 때만)

구간 경계는 **그 시점 표본의 분위수**로 정한다(고정 상수 없음).
  · 거래대금: 33%·67% 분위 → 저/중/고
  · 60분 눌림: 중앙값 → 깊음(<중앙값) / 얕음
  · 당일 위치: 중앙값 → 바닥(<=중앙값) / 중간
  (이 전략의 진입은 대부분 당일 저점 부근이라 당일 위치 값이 좁게 몰린다 — 중앙값으로 나눠야
   그 차원이 실제로 구분력을 가진다. 경계값은 결과에 `cuts` 로 남겨 감사할 수 있게 한다.)

산출
  · mfe_p50        버킷의 청산 MFE 중앙값(비용 전 상승 여력) — `예상 상승폭`
  · hit, hit_ci_low 버킷의 비용차감 승률과 Wilson 95% 하한 — `상승 예측 확률`
  · eta_min        버킷의 목표/고점 도달 소요 시간 중앙값(원장에 그 값이 있을 때만, n>=5)
  · symbol         해당 종목 자체의 청산 이력(n>=3 이면 표시)

경계
  · 읽기 전용(원장 dict 만 받는다). 새 파일을 쓰지 않는다. 네트워크 없음.
  · 값이 없으면 지어내지 않는다(None). 표본이 모자라면 fallback 이라고 명시한다.

사용
  python3 research/rec_cond_forecast.py --selftest
  python3 research/rec_cond_forecast.py --report            # 시장·전략별 버킷 분포(읽기 전용)
  python3 research/rec_cond_forecast.py --preview KRW-O KRW-WIF   # 실제 신호 본문 모의 포맷(발송 0)
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "research"))

VERSION = "COND_BUCKET_WF1"
MIN_BUCKET_N = 20          # 버킷 채택 최소 표본(브리프 고정)
MIN_SYMBOL_N = 3           # 종목 자체 이력 표시 최소 표본
MIN_ETA_N = 5              # 도달 시간 중앙값 표시 최소 표본

# 조건 차원 → (원장 metrics 키 후보들, 라벨). 시장마다 거래대금 통화 키가 다르다(UP=KRW, US=USD).
DIMS = {
    "turnover": (("turnover_60m_krw", "turnover_60m_usd"), "거래대금"),
    "pullback": (("ret_60m_pct",), "60분 눌림"),
    "daypos": (("intraday_pos",), "당일 위치"),
}
# (차원 묶음, 단계 이름) — 위에서부터 n>=20 인 첫 단계를 쓴다.
LADDER = (
    (("turnover", "pullback", "daypos"), "3조건"),
    (("turnover", "pullback"), "2조건"),
    (("turnover", "daypos"), "2조건"),
    (("turnover",), "1조건"),
    (("pullback",), "1조건"),
)


# ─────────────────────────────────────────────────────────────── 통계 유틸
def median(xs):
    xs = sorted(float(x) for x in xs)
    if not xs:
        return None
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2.0


def quantile(xs, q):
    xs = sorted(float(x) for x in xs)
    if not xs:
        return None
    if len(xs) == 1:
        return xs[0]
    pos = (len(xs) - 1) * float(q)
    lo = int(pos)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (pos - lo)


def wilson_low(k, n, z=1.96):
    """Wilson 95% 하한(rec_pipeline.wilson 과 같은 식 — 단일 출처를 깨지 않게 값만 맞춘다)."""
    if not n:
        return None
    p = float(k) / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    r = z * ((p * (1 - p) / n + z * z / (4 * n * n)) ** 0.5)
    return (c - r) / d


def _num(x):
    return float(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else None


def dim_value(dim, src):
    """그 차원의 값 — 원장 metrics dict(또는 표본 행)에서 후보 키 중 처음 있는 숫자."""
    for key in DIMS[dim][0]:
        v = _num((src or {}).get(key))
        if v is not None:
            return v
    return None


# ─────────────────────────────────────────────────────────────── 표본
def closed_samples(rows, *, before_epoch=None):
    """전진 원장 정규화 행 → 버킷용 청산 표본.

    포함 조건: status='closed' · `pnl_pct` 숫자(실제 체결·청산 = no_fill 제외)
               · `no_fill_reason` 없음 · (before_epoch 이 주어지면) 그 이전 청산.
    metrics 의 조건 값은 있는 것만 담는다(없으면 그 차원 매칭에서 빠진다).
    """
    out = []
    for r in rows or []:
        if r.get("status") != "closed":
            continue
        pnl = _num(r.get("pnl_pct"))
        if pnl is None:
            continue
        raw = r.get("raw") or {}
        if raw.get("no_fill_reason"):
            continue
        exit_ep = r.get("exit_epoch") or raw.get("exit_ts_epoch")
        exit_ep = _num(exit_ep)
        if before_epoch is not None and exit_ep is not None and exit_ep > float(before_epoch):
            continue                      # 미래 정보 금지 — 판단 시점 이후 청산은 제외
        m = r.get("metrics") or {}
        row = dict(symbol=str(r.get("symbol") or ""), pnl=pnl, mfe=_num(r.get("mfe_pct")),
                   exit_epoch=exit_ep, entry_epoch=_num(r.get("entry_epoch")),
                   exit_reason=str(r.get("exit_reason") or ""))
        # 도달 시간이 원장에 있으면 같이 넘긴다(없으면 None → 표시 안 함).
        for k in ("mfe_sec", "peak_sec", "tp_sec", "time_to_peak_sec", "hit_tp_sec"):
            row[k] = _num(r.get(k)) if _num(r.get(k)) is not None else _num(raw.get(k))
        for dim in DIMS:
            row[dim] = dim_value(dim, m)
        out.append(row)
    return out


def _eta_minutes(rows):
    """버킷 표본의 목표/고점 도달 소요 시간(분) — 원장에 있는 값만."""
    vals = []
    for r in rows:
        sec = None
        for k in ("mfe_sec", "peak_sec", "tp_sec", "time_to_peak_sec", "hit_tp_sec"):
            v = _num(r.get(k))
            if v is not None and v > 0:
                sec = v
                break
        if sec is None and r.get("exit_reason", "").startswith("TP"):
            e, x = _num(r.get("entry_epoch")), _num(r.get("exit_epoch"))
            if e and x and x > e:
                sec = x - e
        if sec:
            vals.append(sec / 60.0)
    if len(vals) < MIN_ETA_N:
        return None, len(vals)
    return round(median(vals), 1), len(vals)


# ─────────────────────────────────────────────────────────────── 구간 경계
def cuts_for(samples):
    """표본 분포로 구간 경계를 정한다(고정 상수 없음)."""
    tv = [s["turnover"] for s in samples if s.get("turnover") is not None]
    pb = [s["pullback"] for s in samples if s.get("pullback") is not None]
    dp = [s["daypos"] for s in samples if s.get("daypos") is not None]
    return dict(
        turnover=dict(lo=quantile(tv, 1 / 3.0), hi=quantile(tv, 2 / 3.0), n=len(tv)),
        pullback=dict(cut=median(pb), n=len(pb)),
        daypos=dict(cut=median(dp), n=len(dp)),
    )


def classify_value(dim, value, cuts):
    """조건값 → 구간 이름. 경계를 모르면 None(그 차원은 매칭에서 빠진다)."""
    v = _num(value)
    if v is None:
        return None
    if dim == "turnover":
        lo, hi = cuts["turnover"].get("lo"), cuts["turnover"].get("hi")
        if lo is None or hi is None:
            return None
        return "저" if v < lo else ("고" if v >= hi else "중")
    if dim == "pullback":
        c = cuts["pullback"].get("cut")
        return None if c is None else ("깊음" if v < c else "얕음")
    if dim == "daypos":
        c = cuts["daypos"].get("cut")
        return None if c is None else ("바닥" if v <= c else "중간")
    return None


def _label_for(dims, classes):
    bits = []
    for d in dims:
        c = classes.get(d)
        if c is None:
            continue
        if d == "turnover":
            bits.append("유동성 %s" % c)
        elif d == "pullback":
            bits.append("눌림 %s" % c)
        else:
            bits.append("당일 %s" % c)
    return "·".join(bits)


def _bucket_stats(rows):
    mfe = [r["mfe"] for r in rows if r.get("mfe") is not None]
    pnl = [r["pnl"] for r in rows]
    n = len(rows)
    wins = sum(1 for p in pnl if p > 0)
    eta_min, eta_n = _eta_minutes(rows)
    return dict(n=n,
                mfe_p50=(round(median(mfe), 4) if mfe else None), mfe_n=len(mfe),
                hit=(round(wins / n, 4) if n else None),
                hit_n=n, hit_ci_low=(round(wilson_low(wins, n), 4) if n else None),
                mean_pct=(round(sum(pnl) / n, 4) if n else None),
                eta_min=eta_min, eta_n=eta_n)


# ─────────────────────────────────────────────────────────────── 본체
def conditional_forecast(rows, *, current=None, symbol=None, before_epoch=None,
                         min_bucket_n=MIN_BUCKET_N, min_symbol_n=MIN_SYMBOL_N):
    """전진 원장 행 + 현재 신호 조건 → 종목별·조건별 예측치 dict.

    rows       : `rec_market_link.normalize` 로 정규화된 원장 행 전부(closed/open/pending).
    current    : 현재 신호의 metrics dict(`turnover_60m_krw`·`ret_60m_pct`·`intraday_pos`).
    symbol     : 현재 신호 종목 코드(종목 자체 이력 표시용).
    before_epoch: 판단 시점 epoch — 이 시각 이전에 **청산된** 표본만 쓴다(미래 정보 금지).
    """
    cur = current or {}
    samples = closed_samples(rows, before_epoch=before_epoch)
    out = dict(version=VERSION, symbol=str(symbol or ""), before_epoch=before_epoch,
               min_bucket_n=int(min_bucket_n), min_symbol_n=int(min_symbol_n),
               n_sample=len(samples), level=0, dims=[], step="fallback",
               label="전략 전체", fallback=True, bucket=None, cuts=None,
               signal_class={}, symbol_hist=dict(n=0, hit=None, mean_pct=None, mfe_p50=None))
    if not samples:
        out["note"] = "청산 표본 0건 — 조건 버킷을 만들 수 없다(전략 전체 값도 없음)"
        return out

    cuts = cuts_for(samples)
    out["cuts"] = cuts
    classes = {d: classify_value(d, dim_value(d, cur), cuts) for d in DIMS}
    out["signal_class"] = {d: c for d, c in classes.items() if c is not None}

    chosen = None
    for dims, step in LADDER:
        usable = [d for d in dims if classes.get(d) is not None]
        if not usable:
            continue                      # 이 신호에는 그 조건값이 없다
        # 차원 하나라도 값이 없는 표본은 그 단계에서 제외한다(부분 매칭으로 n 을 부풀리지 않는다).
        pool = [r for r in samples if all(r.get(d) is not None for d in usable)]
        hit_rows = [r for r in pool if all(
            classify_value(d, r.get(d), cuts) == classes[d] for d in usable)]
        if len(hit_rows) >= int(min_bucket_n):
            chosen = dict(dims=usable, step=step, rows=hit_rows, pool=len(pool))
            break

    if chosen:
        st = _bucket_stats(chosen["rows"])
        out.update(level=len(chosen["dims"]), dims=chosen["dims"], step=chosen["step"],
                   label=_label_for(chosen["dims"], classes), fallback=False,
                   bucket=dict(st, n_pool=chosen["pool"]))
        out["note"] = ("%s 버킷 n=%d (모집단 %d) — 조건이 같은 과거 청산만 쓴다"
                       % (chosen["step"], st["n"], chosen["pool"]))
    else:
        st = _bucket_stats(samples)
        out.update(level=0, dims=[], step="fallback", label="전략 전체", fallback=True,
                   bucket=dict(st, n_pool=len(samples)))
        out["note"] = ("조건 버킷이 모두 n<%d — 전략 전체(%d건)로 대체" % (min_bucket_n, len(samples)))

    # 종목 자체 이력 — 조건과 무관하게 그 종목의 청산 이력 전체(같은 시점 제한).
    if symbol:
        own = [r for r in samples if r["symbol"] == str(symbol)]
        if own:
            pnl = [r["pnl"] for r in own]
            mfe = [r["mfe"] for r in own if r.get("mfe") is not None]
            wins = sum(1 for p in pnl if p > 0)
            out["symbol_hist"] = dict(n=len(own),
                                      hit=round(wins / len(own), 4),
                                      mean_pct=round(sum(pnl) / len(own), 4),
                                      mfe_p50=(round(median(mfe), 4) if mfe else None),
                                      enough=len(own) >= int(min_symbol_n))
        else:
            out["symbol_hist"] = dict(n=0, hit=None, mean_pct=None, mfe_p50=None, enough=False)
    return out


def market_label(dim):
    return DIMS[dim][1] if dim in DIMS else dim


# ─────────────────────────────────────────────────────────────── 자체검증
def _synth(n=120, seed=7):
    """합성 표본 — 거래대금·눌림·위치가 결과에 실제로 영향을 주도록 만든다."""
    import random
    rnd = random.Random(seed)
    rows = []
    for i in range(n):
        tv = 10.0 ** (7 + 3 * rnd.random())          # 1e7 ~ 1e10
        pb = -1.5 - 3.0 * rnd.random()               # -1.5 ~ -4.5
        dp = 0.15 * rnd.random()                     # 0 ~ 0.15
        base = 1.0 + (0.6 if tv >= 1e9 else 0.0) + (0.5 if pb < -3.0 else 0.0)
        mfe = round(base + rnd.random(), 3)
        pnl = round(base - 0.25 + (rnd.random() - 0.5), 3)
        rows.append(dict(status="closed", pnl_pct=pnl, mfe_pct=mfe,
                         symbol="S%d" % (i % 40), exit_epoch=1000 + i, entry_epoch=900 + i,
                         exit_reason="120분 만기",
                         metrics=dict(turnover_60m_krw=tv, ret_60m_pct=pb, intraday_pos=dp),
                         raw={}))
    return rows


def selftest(verbose=True):
    checks = []

    def chk(name, ok, detail=None):
        checks.append(dict(name=name, ok=bool(ok), detail=detail))
        if verbose:
            print(("PASS " if ok else "FAIL ") + name + ("" if ok else " %s" % (detail,)))
        return ok

    rows = _synth(n=400)
    hi = dict(turnover_60m_krw=5e9, ret_60m_pct=-1.6, intraday_pos=0.02)
    lo = dict(turnover_60m_krw=4e7, ret_60m_pct=-4.2, intraday_pos=0.12)
    a = conditional_forecast(rows, current=hi, symbol="S1", before_epoch=9000)
    b = conditional_forecast(rows, current=lo, symbol="S2", before_epoch=9000)
    chk("C1 조건이 다르면 예측이 다르다", a["bucket"]["mfe_p50"] != b["bucket"]["mfe_p50"]
        and a["label"] != b["label"], (a["label"], a["bucket"]["mfe_p50"], b["label"], b["bucket"]["mfe_p50"]))
    chk("C2 3조건 버킷 채택", a["level"] == 3 and a["step"] == "3조건" and a["bucket"]["n"] >= MIN_BUCKET_N,
        (a["level"], a["bucket"]["n"]))
    chk("C3 버킷 n 은 모집단보다 작다", a["bucket"]["n"] < a["n_sample"], (a["bucket"]["n"], a["n_sample"]))
    chk("C4 승률·Wilson 하한", 0 < a["bucket"]["hit"] <= 1
        and a["bucket"]["hit_ci_low"] is not None and a["bucket"]["hit_ci_low"] < a["bucket"]["hit"],
        a["bucket"])
    chk("C5 조건 라벨에 세 차원", all(k in a["label"] for k in ("유동성", "눌림", "당일")), a["label"])

    # 표본이 모자라면 한 단계씩 내려가고, 끝까지 모자라면 fallback
    tiny = _synth(n=12)
    c = conditional_forecast(tiny, current=hi, symbol="S1", before_epoch=2000)
    chk("C6 표본 부족 → fallback(전략 전체)", c["fallback"] is True and c["level"] == 0
        and c["bucket"]["n"] == c["n_sample"], (c["level"], c["level"], c["bucket"]["n"]))
    mid = conditional_forecast(_synth(n=60), current=hi, before_epoch=2000)
    chk("C7 3조건이 모자라면 넓은 단계로", mid["level"] in (1, 2) and mid["fallback"] is False,
        (mid["level"], mid["step"], mid["bucket"]["n"]))

    # 미래 정보 금지 — 판단 시점 이후 청산 제외
    future = _synth(n=40)
    for r in future:
        r["exit_epoch"] = 9000
    f = conditional_forecast(future, current=hi, before_epoch=2000)
    chk("C8 판단 시점 이후 청산은 표본에서 제외", f["n_sample"] == 0 and f["bucket"] is None, f["n_sample"])
    # no_fill·미청산 행 제외
    mixed = _synth(n=30) + [dict(status="closed", pnl_pct=None, mfe_pct=1.0, metrics={}, raw={}),
                            dict(status="open", pnl_pct=None, mfe_pct=None, metrics={}, raw={}),
                            dict(status="closed", pnl_pct=0.5, mfe_pct=1.0, exit_epoch=10,
                                 metrics={}, raw=dict(no_fill_reason="price_gap"))]
    chk("C9 no_fill·미청산 제외", conditional_forecast(mixed, current={}, before_epoch=2000)["n_sample"] == 30,
        conditional_forecast(mixed, current={}, before_epoch=2000)["n_sample"])
    # 종목 자체 이력
    own_many = conditional_forecast(_synth(n=120), current=hi, symbol="S3", before_epoch=2000)
    chk("C10 종목 자체 n>=3 → enough", own_many["symbol_hist"]["n"] >= 3
        and own_many["symbol_hist"]["enough"] is True, own_many["symbol_hist"])
    own_none = conditional_forecast(_synth(n=120), current=hi, symbol="NOPE", before_epoch=2000)
    chk("C11 종목 자체 표본 없음 → n=0", own_none["symbol_hist"]["n"] == 0
        and own_none["symbol_hist"]["enough"] is False, own_none["symbol_hist"])
    # 조건값이 없는 시장(예: US intraday_pos 없음) → 그 차원만 빼고 매칭
    us = conditional_forecast(_synth(n=120), current=dict(turnover_60m_krw=5e9, ret_60m_pct=-1.6),
                              symbol="X", before_epoch=2000)
    chk("C12 조건값 없는 차원은 매칭에서 제외", "daypos" not in us["dims"] and us["level"] >= 1,
        (us["dims"], us["level"]))
    # 도달 시간 — 원장에 있으면 중앙값, 없으면 None
    with_eta = _synth(n=60)
    for r in with_eta:
        r["tp_sec"] = 1800
        r["exit_reason"] = "TP"
    e = conditional_forecast(with_eta, current=hi, before_epoch=2000)
    chk("C13 도달 시간 중앙값(원장 값)", e["bucket"]["eta_min"] == 30.0 and e["bucket"]["eta_n"] >= 5,
        e["bucket"])
    chk("C14 도달 시간 값 없으면 None", a["bucket"]["eta_min"] is None, a["bucket"]["eta_min"])
    chk("C15 경계는 표본 분위수(cuts 기록)", a["cuts"]["turnover"]["lo"] is not None
        and a["cuts"]["pullback"]["cut"] is not None, a["cuts"])

    ok = sum(1 for c in checks if c["ok"])
    if verbose:
        print("\n%d/%d PASS" % (ok, len(checks)))
    return 0 if ok == len(checks) else 1


# ─────────────────────────────────────────────────────────────── 읽기 전용 리포트
def _load_rows(spec):
    import rec_market_link as ML
    doc, rows, age, err = ML.read_source(spec)
    return rows, err


def report():
    import rec_market_link as ML
    out = dict(version=VERSION, min_bucket_n=MIN_BUCKET_N, markets={})
    for spec in ML.SPECS:
        rows, err = _load_rows(spec)
        samples = closed_samples(rows)
        d = dict(ledger=spec["ledger"], closed_samples=len(samples), error=err)
        if samples:
            cuts = cuts_for(samples)
            d["cuts"] = cuts
            dist = {}
            for r in samples:
                k = "%s/%s/%s" % (classify_value("turnover", r.get("turnover"), cuts),
                                  classify_value("pullback", r.get("pullback"), cuts),
                                  classify_value("daypos", r.get("daypos"), cuts))
                dist[k] = dist.get(k, 0) + 1
            d["buckets"] = dict(sorted(dist.items(), key=lambda kv: -kv[1]))
            d["mfe_p50_all"] = median([r["mfe"] for r in samples if r["mfe"] is not None])
        out["markets"]["%s/%s" % (spec["market"], spec["strategy"])] = d
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


# ─────────────────────────────────────────────────────────────── 모의 포맷(발송 0)
def preview(symbols, db_path=None, market="UP", strategy="UP_GEN3", verbose=True):
    """기록된 실제 신호(KRW-O·KRW-WIF 등)를 그대로 입력으로 본문을 **모의 포맷**한다.

    · 실제 텔레그램 발송 0 — `REC_SURGE_ALERT_NO_SEND=1` + 모의 발송자만 쓴다.
    · 신호 값은 운영 원장(`state/rec_live.db` 의 rec_item)에서 그대로 읽는다.
    · 임시 DB 에 원장을 쓰고, mock 발송자가 받은 본문을 돌려준다(운영 원장 무변경).
    """
    import os
    os.environ["REC_SURGE_ALERT_NO_SEND"] = "1"           # 어떤 경로로도 실발송 금지
    os.environ.setdefault("TG_MOCK_DIR", "/tmp/tg_mock_cond")
    import rec_market_link as ML
    import rec_surge_alert as SA

    db = Path(db_path or (ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"))
    spec = next(s for s in ML.SPECS if s["market"] == market and s["strategy"] == strategy)
    rows, err = _load_rows(spec)
    if err:
        raise SystemExit("원장 읽기 실패: %s" % err)
    stats = ML.strategy_stats(rows)
    con = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=5)
    res = []
    tmpdir = Path(tempfile.mkdtemp(prefix="cond_preview_"))
    tcon = sqlite3.connect(tmpdir / "t.db")
    tcon.executescript(SA.SCHEMA)
    mock = SA._MockSender(tmpdir / "mock")
    cfg = SA.load_config(Path("/nonexistent.json"))
    cfg["enabled"] = True
    cfg["send_mode"] = "mock"
    cfg["markets"] = {m: dict(enabled=True, min_jump_pct=5.0) for m in SA.MARKETS}
    cfg["precursor"] = dict(cfg.get("precursor") or {}, enabled=True, allow_unverified=True,
                            unverified_enabled_at=0, cooldown_sec=0, max_per_round=99,
                            max_per_day={"UP": 999, "KR": 999, "US": 999})
    for sym in symbols:
        r = con.execute("SELECT rec_id, created_at, tier FROM recommendation WHERE symbol=? AND market=?"
                        " ORDER BY created_at DESC LIMIT 1", (sym, market)).fetchone()
        if not r:
            res.append(dict(symbol=sym, error="recommendation_missing"))
            continue
        rid, created, tier = r
        items_raw = dict(con.execute("SELECT item_key, COALESCE(value, text_value) FROM rec_item"
                                     " WHERE rec_id=?", (rid,)).fetchall())
        ev = con.execute("SELECT detail_json FROM surge_event WHERE event_key=?"
                         " AND stage='precursor'", ("rec|" + rid,)).fetchone()
        alert = (json.loads(ev[0]).get("alert") or {}) if ev and ev[0] else {}
        dec = int(items_raw.get("recommend_ts") or alert.get("base_ts") or time.time())
        reason = str(items_raw.get("rationale") or "")
        metrics = {}
        for key, dim in (("turnover_60m_krw", "turnover_60m_krw"),
                         ("ret_60m_pct", "ret_60m_pct"), ("intraday_pos", "intraday_pos")):
            for part in reason.replace("·", "|").split("|"):
                part = part.strip()
                if key == "turnover_60m_krw" and part.startswith("60분거래대금"):
                    metrics[key] = float(part.split()[-1])
                if key == "ret_60m_pct" and part.startswith("60분 "):
                    metrics[key] = float(part.split()[-1])
                if key == "intraday_pos" and part.startswith("당일위치"):
                    metrics[key] = float(part.split()[-1])
        cond = conditional_forecast(rows, current=metrics, symbol=sym, before_epoch=dec)
        items = dict(
            strategy=strategy, model_version=items_raw.get("model_version") or spec["version"],
            sell_target_pct=spec["target_pct"], downside_risk_pct=items_raw.get("downside_risk_pct"),
            cost_bp=items_raw.get("cost_bp"), horizon_sec=items_raw.get("horizon_sec") or 3600,
            horizon_label=items_raw.get("horizon_label") or "PT60M",
            exp_rise_pct=(alert or {}).get("exp_rise_pct"), exp_rise_basis_n=(alert or {}).get("exp_rise_basis_n"),
            pred_state="estimated", model_prob=None, model_prob_state="unmeasured", eta_range=None)
        out = SA.alert_candidate(
            tcon, market=market, symbol=sym, symbol_name=str(items_raw.get("symbol_name") or sym),
            rec_id="preview-%s" % rid, tier=tier, recv_ts=int(items_raw.get("first_received_ts") or dec),
            decision_ts=dec, observed_px=float(items_raw.get("observed_price") or 0.0),
            valid_until=dec + int(spec["valid_sec"]),
            rationale=reason, items=items, stats=stats,
            zone=(float(items_raw.get("entry_zone_low") or 0), float(items_raw.get("entry_zone_high") or 0)),
            cfg=cfg, sender=mock, now=int(time.time()), cond=cond)
        text = mock.texts[-1] if mock.texts else ""
        res.append(dict(symbol=sym, name=items_raw.get("symbol_name"), rec_id=rid, tier=tier,
                        signals=metrics, cond=cond, state=out.get("state"), sent=out.get("sent"),
                        text=text))
        if verbose:
            print("=" * 72)
            print(text or "(본문 없음 — state=%s)" % out.get("state"))
    con.close()
    tcon.close()
    if verbose and len(res) > 1:
        print("\n%-10s %-10s %-6s %-8s %-22s %-9s %-8s" % ("종목", "거래대금", "눌림", "당일위치",
                                                          "조건 버킷", "예상상승", "확률"))
        for r in res:
            if r.get("error"):
                print("%-10s %s" % (r["symbol"], r["error"]))
                continue
            c = r["cond"] or {}
            b = c.get("bucket") or {}
            s = r.get("signals") or {}
            print("%-10s %-10s %-6s %-8s %-22s %-9s %-8s" % (
                r["symbol"],
                ("%.3g" % s.get("turnover_60m_krw")) if s.get("turnover_60m_krw") is not None else "-",
                ("%.2f" % s.get("ret_60m_pct")) if s.get("ret_60m_pct") is not None else "-",
                ("%.4f" % s.get("intraday_pos")) if s.get("intraday_pos") is not None else "-",
                "%s n=%s" % (c.get("label"), b.get("n")),
                ("%+.2f%%" % b["mfe_p50"]) if b.get("mfe_p50") is not None else "-",
                ("%.1f%%" % (b["hit"] * 100)) if b.get("hit") is not None else "-"))
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--preview", nargs="*", default=None)
    ap.add_argument("--db", default=None)
    a = ap.parse_args()
    if a.selftest:
        return selftest()
    if a.report:
        report()
        return 0
    if a.preview is not None:
        preview(a.preview or ["KRW-O", "KRW-WIF"], db_path=a.db)
        return 0
    ap.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
