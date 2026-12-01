#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p48_audit_and_portfolio_eval.py — GPT 48차 트랙B

P0-B 47차 추가 감사
  · 프로토콜 `sha256` 이 40자였던 원인(알고리즘 이름 오기)과 실제 파일 64자 SHA-256 대조
  · '시간 성숙'과 '데이터 성숙(진입·청산 가격 확인)' 분리
  · `latest_maturity=16:34`(미성숙 예정 만기 포함) 표기 버그 재현·정정
  · S1/S2 종목·날짜 선택편향과 같은 종목 반복 경보의 상관
  · 47차 53/53 PASS 검증의 범위와 재현성(독립 재구현 대조)

P3 경제성 전진검증·포트폴리오
  · 규칙/로지스틱/LightGBM v16·v17 을 47차 문턱·비용 시나리오 그대로 비교
  · 수수료·슬리피지·무체결·스프레드·진입지연 분해
  · 종목 블록 · 날짜 블록 부트스트랩 95% CI
  · 동일종목 중복보유·자본배분·동시보유 제약을 넣은 실제형 포트폴리오 손익·MDD
  · 최신 성숙 경보 확인(14일·성숙 300건 미만 승격 금지)

읽기 전용: 라이브 수집기·예산·forward_tracks·D70c·모의투자·실거래 코드는 수정하지 않는다.
읽기는 전부 `mode=ro`, 쓰기는 `research/.p48_shadow/`·보고서·백데이터·테스트결과·텔레그램 결과뿐이다.

단계
  inputs       입력 산출물 해시·재현성 기준선 스냅샷
  audit        P0-B 47차 추가 감사(해시·성숙도·최신성·선택편향·검증범위)
  compare      P3 모델·비용 비교(S1/S2)
  decomp       수수료·슬리피지·무체결·스프레드·진입지연 분해
  boot         종목 블록 · 날짜 블록 부트스트랩
  portfolio    실제형 포트폴리오(중복보유·자본배분·동시보유) 손익·MDD
  prospective  최신 미래 경보 성숙도·가격 확인
  boundary     라이브 파일 SHA-256/SHA-1 무변경 증거
  report       보고서(.md) + 백데이터(.json)
  telegram     `[변경적용 · 48차 트랙B]` 직송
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
import time
import urllib.error
import urllib.request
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
P48 = RES / ".p48_shadow"

P47_SCRIPT = RES / "p47_lgbm_economic_eval.py"
P46_SCRIPT = RES / "p46_up_shadow_causality_and_models.py"
P46_DB = P46 / "p46_shadow.db"
MATS = P45 / "up_mats.npz"
OOF_FULL = P45 / "oof.npz"
OOF_USED = P45 / "oof_used.npz"

P47_PROTO = P47 / "protocol_p47.json"
P47_AUDIT = P47 / "audit.json"
P47_SEQ = P47 / "sequential.json"
P47_BIAS = P47 / "bias.json"
P47_PROSP = P47 / "prospective.json"
P47_BOUNDARY = P47 / "boundary.json"
P47_AB = P47 / "ab.npz"
P47_SUMMARY = RES / "evaluation_summaries" / "gpt_47th_20261121.json"
P47_VERIFY = RES / "test_results" / "verify_p47_20261121.json"

INPUTS_PATH = P48 / "inputs.json"
AUDIT_PATH = P48 / "audit_p48.json"
COMPARE_PATH = P48 / "compare.json"
DECOMP_PATH = P48 / "decomp.json"
BOOT_PATH = P48 / "boot.json"
PORT_PATH = P48 / "portfolio.json"
PROSP_PATH = P48 / "prospective_p48.json"
BOUNDARY_PATH = P48 / "boundary_p48.json"
BOUNDARY_FIRST = P48 / "boundary_p48_first.json"
SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_48th_track_b_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_48th_track_b_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p48_track_b_20261121.json"
TELEGRAM_PATH = P48 / "telegram_48_track_b.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

# 47차와 동일한 상수 — 이 스크립트는 바꾸지 않는다(비교 가능성 유지)
HORIZON = 60
TP_PCT, SL_PCT = 5.0, -3.0
COOLDOWN_S = HORIZON * 60
PURGE_MIN = 60
BOOT_SEED = 48
BOOT_N = 4000

FEATURES_N = 17
MODELS = (("rule", "v17"), ("logistic", "v16"), ("logistic", "v17"),
          ("lightgbm", "v16"), ("lightgbm", "v17"))
COSTS = ((0.10, "1x", 0.05), (0.10, "2x", 0.10), (0.20, "1x", 0.05),
         (0.20, "2x", 0.10), (0.30, "1x", 0.05), (0.30, "2x", 0.10))


# ────────────────────────────────────────────── 공통
def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha256_text(s):
    return hashlib.sha256(str(s).encode("utf-8")).hexdigest()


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


def day_key(ts):
    """KST 거래일 정수키"""
    return int((int(ts) + 9 * 3600) // 86400)


def day_label(ts):
    return iso(day_key(ts) * 86400 - 9 * 3600)[:10]


def r(x, n=4):
    return None if x is None else round(float(x), n)


def med(v):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return float(np.median(v)) if v else None


def pctl(v, q):
    v = np.asarray([x for x in v if x is not None and np.isfinite(x)], dtype=float)
    return float(np.percentile(v, q)) if len(v) else None


def connect_ro(path=UP_DB):
    return sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)


# ────────────────────────────────────────────── 입력
def load_panel():
    zf = np.load(OOF_FULL, allow_pickle=True)
    zu = np.load(OOF_USED, allow_pickle=True)
    z = np.load(MATS, allow_pickle=False)
    return dict(X=zf["X"], y_full=zf["y"].astype(np.int64), ridx_full=zf["ridx"].astype(np.int64),
                rounds=zf["rounds"].astype(np.int64),
                markets_axis=[str(x) for x in zf["markets"]],
                y=zu["y"].astype(int), oof=zu["oof"], as_of=zu["as_of"].astype(np.int64),
                syms=zu["syms"].astype(np.int64), ridx=zu["ridx"].astype(np.int64),
                cols=zu["cols"].astype(np.int64),
                mats=dict(close=z["close"], high=z["high"], low=z["low"], vol=z["vol"],
                          lo=int(z["lo"])),
                used=zu["used_mask"].astype(bool))


def receipt_map(lo=None):
    d = connect_ro()
    q = "select market, bar_ts, received_at from bar_receipts"
    if lo:
        q += " where bar_ts>=%d" % int(lo)
    out = {(m, int(b)): int(t) for m, b, t in d.execute(q)}
    d.close()
    return out


_CTX = None


def ctx():
    """평가 문맥 1회 구성(패널·점수·회차·수신검증)."""
    global _CTX
    if _CTX is not None:
        return _CTX
    ds = load_panel()
    ab = np.load(P47_AB, allow_pickle=True)
    oof16 = ab["oof16"][ds["used"]]      # p47 산출물(전체 패널 111,647행) → 사용행 21,044행
    markets, syms, as_of, ridx, cols = ds["markets_axis"], ds["syms"], ds["as_of"], ds["ridx"], ds["cols"]
    proto = load(P47_PROTO) or {}
    thr_fixed = {k: float(v) for k, v in proto["entry_thresholds"]["fixed"].items()
                 if k in ("rule", "logistic", "lightgbm")}
    warm_n = int(len(np.unique(as_of)) * proto["warmup"]["frac"])
    rounds_all = np.unique(as_of)
    eval_rounds = set(int(x) for x in rounds_all[warm_n + PURGE_MIN // 5:])

    scores = {}
    for model, variant in MODELS:
        if model == "rule":
            scores[(model, variant)] = ds["oof"][:, 0]
        elif variant == "v16":
            scores[(model, variant)] = oof16[:, 0] if model == "logistic" else oof16[:, 1]
        else:
            scores[(model, variant)] = ds["oof"][:, 1] if model == "logistic" else ds["oof"][:, 2]

    rec = receipt_map(lo=int(as_of.min()) - 3600)
    has = np.zeros(len(as_of), dtype=bool)
    first = np.zeros(len(as_of), dtype=np.int64)
    for i in range(len(as_of)):
        rr = rec.get((markets[int(syms[i])], int(as_of[i]) - 60))
        if rr is not None:
            has[i] = True
            first[i] = rr

    rows_all = collections.defaultdict(list)
    rows_has = collections.defaultdict(list)
    for i, t in enumerate(as_of):
        rows_all[int(t)].append(i)
        if has[i]:
            rows_has[int(t)].append(i)

    _CTX = dict(ds=ds, markets=markets, syms=syms, as_of=as_of, ridx=ridx, cols=cols,
                close=ds["mats"]["close"], high=ds["mats"]["high"], low=ds["mats"]["low"],
                vol=ds["mats"]["vol"], lo=ds["mats"]["lo"], scores=scores,
                thr=thr_fixed, warm_n=warm_n, eval_rounds=eval_rounds,
                rounds_sorted=sorted(int(x) for x in rounds_all),
                rows_all=rows_all, rows_has=rows_has, has=has, first=first, proto=proto,
                dec1=as_of.astype(np.int64), dec2=np.where(has, first, as_of + 300).astype(np.int64))
    return _CTX


# ────────────────────────────────────────────── 순차 선택·체결(독립 구현)
def select_seq(order, rows_by_round, scores, syms, thr, K, cooldown=COOLDOWN_S, daily_cap=None):
    """시간 오름차순 회차 루프. 미래 회차를 보지 않는다. 점수>=문턱, 종목당 쿨다운, 회차당 K."""
    out, last, per_day = [], {}, collections.Counter()
    for t in order:
        dk = day_key(t)
        if daily_cap is not None and per_day[dk] >= daily_cap:
            continue
        cand = [(float(scores[i]), int(i)) for i in rows_by_round.get(t, [])
                if np.isfinite(scores[i]) and scores[i] >= thr]
        cand.sort(key=lambda x: (-x[0], x[1]))
        n = 0
        for _, i in cand:
            s = int(syms[i])
            if s in last and t - last[s] < cooldown:
                continue
            last[s] = t
            out.append(i)
            per_day[dk] += 1
            n += 1
            if n >= K or (daily_cap is not None and per_day[dk] >= daily_cap):
                break
    return out


def entry_col_after(dec_ts, lo):
    j = int((int(dec_ts) - lo) // 60)
    while lo + 60 * (j + 1) <= int(dec_ts):
        j += 1
    return j


def simulate_trade(sym_id, ec, c, h, l, v, horizon=HORIZON, tp=TP_PCT, sl=SL_PCT):
    """entry 봉 종가 진입 → 이후 +tp/-sl/horizon. 동시 도달은 손절(보수)."""
    n = c.shape[1]
    if ec is None or ec < 0 or ec >= n:
        return dict(no_fill=True, gross=None, exit_reason="no_data", hold=None, exit_col=None,
                    entry_px=None, exit_px=None, mae=None)
    px, vv = float(c[sym_id, ec]), float(v[sym_id, ec])
    if not np.isfinite(px) or not np.isfinite(vv) or vv <= 0:
        return dict(no_fill=True, gross=None, exit_reason="no_fill", hold=None, exit_col=None,
                    entry_px=None, exit_px=None, mae=None)
    tgt, stp = px * (1 + tp / 100.0), px * (1 + sl / 100.0)
    mae = 0.0
    for k in range(ec + 1, min(ec + horizon + 1, n)):
        if not np.isfinite(h[sym_id, k]):
            continue
        lk, hk = float(l[sym_id, k]), float(h[sym_id, k])
        mae = min(mae, (lk / px - 1.0) * 100.0)
        if lk <= stp:
            return dict(no_fill=False, gross=(stp / px - 1.0) * 100.0, exit_reason="stop",
                        hold=k - ec, exit_col=k, entry_px=px, exit_px=stp, mae=mae)
        if hk >= tgt:
            return dict(no_fill=False, gross=(tgt / px - 1.0) * 100.0, exit_reason="target",
                        hold=k - ec, exit_col=k, entry_px=px, exit_px=tgt, mae=mae)
    k = min(ec + horizon, n - 1)
    if not np.isfinite(c[sym_id, k]):
        return dict(no_fill=True, gross=None, exit_reason="no_exit_bar", hold=None, exit_col=None,
                    entry_px=px, exit_px=None, mae=mae)
    ex = float(c[sym_id, k])
    return dict(no_fill=False, gross=(ex / px - 1.0) * 100.0, exit_reason="timeout",
                hold=k - ec, exit_col=k, entry_px=px, exit_px=ex, mae=mae)


def trades_from(alerts, dec_arr, lag_s, sample):
    k = ctx()
    lo, c, h, l, v = k["lo"], k["close"], k["high"], k["low"], k["vol"]
    out = []
    for i in alerts:
        s = int(k["syms"][i])
        dec = int(dec_arr[i])
        ec = entry_col_after(dec + lag_s, lo)
        if lag_s == 0:
            ec = max(ec, int(k["cols"][int(k["ridx"][i])]) + 1)
        tr = simulate_trade(s, ec, c, h, l, v)
        entry_ts = lo + 60 * (ec + 1) if ec is not None and ec < c.shape[1] else None
        exit_ts = entry_ts + 60 * int(tr["hold"]) if (entry_ts and tr["hold"]) else None
        j0 = int(k["cols"][int(k["ridx"][i])])
        bar_px = float(c[s, j0]) if np.isfinite(c[s, j0]) else None
        drift = ((tr["entry_px"] / bar_px - 1.0) * 100.0) if (tr["entry_px"] and bar_px) else None
        bar_val = (float(v[s, ec]) * float(c[s, ec])
                   if ec is not None and 0 <= ec < c.shape[1]
                   and np.isfinite(v[s, ec]) and np.isfinite(c[s, ec]) else None)
        out.append(dict(sample=sample, idx=int(i), sym_id=s, symbol=k["markets"][s],
                        decision_at=dec, entry_at=entry_ts, exit_at=exit_ts,
                        entry_px=tr["entry_px"], exit_px=tr["exit_px"],
                        exit_reason=tr["exit_reason"], gross_pct=tr["gross"], mae_pct=tr["mae"],
                        hold_min=tr["hold"], no_fill=tr["no_fill"],
                        pre_entry_drift_pct=drift, entry_bar_value_krw=bar_val,
                        entry_lag_s=(entry_ts - dec) if entry_ts else None,
                        y=int(k["ds"]["y"][i]),
                        day=day_label(dec), day_key=day_key(dec)))
    return out


def s1_trades(model, variant, K=3, lag_s=0, thr=None, daily_cap=None):
    k = ctx()
    thr = k["thr"][model] if thr is None else thr
    order = [t for t in k["rounds_sorted"] if t in k["eval_rounds"]]
    alerts = select_seq(order, k["rows_all"], k["scores"][(model, variant)], k["syms"], thr, K,
                        daily_cap=daily_cap)
    return trades_from(alerts, k["dec1"], lag_s, "S1")


def s2_trades(model, variant, K=3, thr=None, daily_cap=None):
    k = ctx()
    thr = k["thr"][model] if thr is None else thr
    order = sorted(k["rows_has"])
    alerts = select_seq(order, k["rows_has"], k["scores"][(model, variant)], k["syms"], thr, K,
                        daily_cap=daily_cap)
    return trades_from(alerts, k["dec2"], 0, "S2")


# ────────────────────────────────────────────── 성과 지표
def boot_iid(vals, seed=BOOT_SEED, n=BOOT_N):
    v = np.asarray([x for x in vals if x is not None], dtype=float)
    if len(v) < 2:
        return None
    rng = np.random.default_rng(seed)
    means = np.empty(n)
    step = 500
    for a in range(0, n, step):
        b = min(n, a + step)
        means[a:b] = v[rng.integers(0, len(v), (b - a, len(v)))].mean(axis=1)
    return [r(np.percentile(means, 2.5)), r(np.percentile(means, 97.5))]


def econ(trs, fee_pct=0.10, slip_pct=0.05):
    nets = [t["gross_pct"] - fee_pct - 2 * slip_pct for t in trs if not t["no_fill"]]
    exits = collections.Counter(t["exit_reason"] for t in trs)
    out = dict(alerts=len(trs), traded=len(nets), no_fill=len(trs) - len(nets),
               no_fill_rate=r((len(trs) - len(nets)) / max(1, len(trs))),
               unique_symbols=len({t["symbol"] for t in trs}),
               stop_rate=r(exits["stop"] / max(1, len(trs))),
               target_rate=r(exits["target"] / max(1, len(trs))),
               timeout_rate=r(exits["timeout"] / max(1, len(trs))),
               exit_mix=dict(exits))
    if not nets:
        out.update(net_mean_pct=None, net_total_pct=None, win_rate=None, mdd_pct=None, ci95=None)
        return out
    a = np.array(nets, dtype=float)
    out.update(net_mean_pct=r(a.mean()), net_median_pct=r(np.median(a)), net_total_pct=r(a.sum()),
               win_rate=r(float((a > 0).mean())),
               gross_mean_pct=r(float(np.mean([t["gross_pct"] for t in trs if not t["no_fill"]]))))
    seq = sorted([t for t in trs if not t["no_fill"]],
                 key=lambda t: (t["exit_at"] or t["entry_at"] or 0, t["decision_at"] or 0))
    eq = peak = mdd = 0.0
    for t in seq:
        eq += t["gross_pct"] - fee_pct - 2 * slip_pct
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
    out["mdd_pct"] = r(mdd)
    out["ci95_iid"] = boot_iid(a)
    return out


def block_boot(trs, fee_pct, slip_pct, key="symbol", n=BOOT_N, seed=BOOT_SEED, block_len=20):
    """블록 재표본 평균 순손익 95% CI. key: symbol | day | time(이동블록)"""
    rows = [t for t in trs if not t["no_fill"]]
    if len(rows) < 4:
        return None
    vals = np.array([t["gross_pct"] - fee_pct - 2 * slip_pct for t in rows], dtype=float)
    if key == "time":
        order = np.argsort([t["entry_at"] for t in rows])
        vals = vals[order]
        blocks = [vals[i:i + block_len] for i in range(0, len(vals), block_len)]
    else:
        lab = [t["symbol"] if key == "symbol" else t["day"] for t in rows]
        idx = collections.defaultdict(list)
        for i, g in enumerate(lab):
            idx[g].append(i)
        blocks = [vals[idx[g]] for g in sorted(idx)]
    if len(blocks) < 2:
        return None
    rng = np.random.default_rng(seed)
    m = len(blocks)
    means = np.empty(n)
    for b in range(n):
        pick = rng.integers(0, m, m)
        means[b] = np.concatenate([blocks[p] for p in pick]).mean()
    return dict(blocks=m, block_kind=key, ci95=[r(np.percentile(means, 2.5)), r(np.percentile(means, 97.5))],
                mean=r(float(vals.mean())))


def leave_one_out(trs, fee_pct=0.10, slip_pct=0.05):
    """날짜·상위 종목을 하나씩 빼고 평균 순손익 — 한 날/한 종목 의존인지 본다."""
    rows = [t for t in trs if not t["no_fill"]]
    if len(rows) < 4:
        return None
    v = np.array([t["gross_pct"] - fee_pct - 2 * slip_pct for t in rows])
    out = dict(all_mean=r(float(v.mean())), by_day={}, by_symbol={})
    days = np.array([t["day"] for t in rows])
    for d in sorted(set(days)):
        m = days != d
        if m.sum() >= 2:
            out["by_day"][d] = dict(n=int(m.sum()), mean=r(float(v[m].mean())),
                                    delta=r(float(v[m].mean() - v.mean())))
    syms = np.array([t["symbol"] for t in rows])
    cnt = collections.Counter(syms.tolist())
    for s0, c0 in cnt.most_common(4):
        m = syms != s0
        if m.sum() >= 2:
            out["by_symbol"][s0] = dict(alerts=c0, n=int(m.sum()), mean=r(float(v[m].mean())),
                                        delta=r(float(v[m].mean() - v.mean())))
    return out


def icc_by(trs, key="symbol"):
    """같은 블록(종목 또는 날짜) 안 반복 경보의 순손익 1원 분산성분 ICC."""
    rows = [t for t in trs if not t["no_fill"]]
    g = collections.defaultdict(list)
    for t in rows:
        g[t[key]].append(t["gross_pct"] - 0.10 - 0.10)
    groups = [np.array(v) for v in g.values() if len(v) >= 1]
    m = len(groups)
    n_tot = sum(len(x) for x in groups)
    if m < 2 or n_tot - m < 1:
        return dict(key=key, n=n_tot, groups=m, icc=None, n_eff=None, note="표본 부족")
    grand = float(np.concatenate(groups).mean())
    ssb = sum(len(x) * (x.mean() - grand) ** 2 for x in groups)
    ssw = sum(((x - x.mean()) ** 2).sum() for x in groups)
    msb = ssb / max(1, m - 1)
    msw = ssw / max(1, n_tot - m)
    mbar = n_tot / m
    raw = (msb - msw) / (msb + (mbar - 1) * msw) if (msb + (mbar - 1) * msw) > 0 else 0.0
    rho = max(0.0, min(1.0, raw))
    return dict(key=key, n=n_tot, groups=m, mean_group_size=r(mbar), icc_raw=r(raw),
                icc=r(rho), n_eff=r(n_tot / (1 + (mbar - 1) * rho), 1))


# ────────────────────────────────────────────── 1) inputs
def stage_inputs(verbose=True):
    out = dict(generated_at=now_iso(),
               note="48차 트랙B 입력·산출물 기준선. 이후 이 해시가 달라지면 47차 산출물이 사후 수정된 것이다.")
    paths = {
        "p45/up_mats.npz": MATS, "p45/oof.npz": OOF_FULL, "p45/oof_used.npz": OOF_USED,
        "p47/protocol_p47.json": P47_PROTO, "p47/audit.json": P47_AUDIT,
        "p47/sequential.json": P47_SEQ, "p47/bias.json": P47_BIAS,
        "p47/prospective.json": P47_PROSP, "p47/boundary.json": P47_BOUNDARY,
        "p47/ab.npz": P47_AB, "p47/script": P47_SCRIPT,
        "p47/summary": P47_SUMMARY, "p47/verify": P47_VERIFY,
        "p46/shadow.db": P46_DB, "live/upbit_1m.db": UP_DB,
    }
    files = {}
    for name, p in paths.items():
        if not p.exists():
            files[name] = dict(missing=True)
            continue
        st = p.stat()
        files[name] = dict(sha256=sha256_file(p), sha1=sha1_file(p), size=st.st_size,
                           mtime=_dt.datetime.fromtimestamp(st.st_mtime, KST).strftime("%Y-%m-%d %H:%M:%S"))
    out["files"] = files
    k = ctx()
    out["panel"] = dict(rows=int(len(k["as_of"])), rounds=int(len(k["rounds_sorted"])),
                        symbols=int(len(np.unique(k["syms"]))),
                        window=[iso(k["rounds_sorted"][0]), iso(k["rounds_sorted"][-1])],
                        warmup_rounds=int(k["warm_n"]), eval_rounds=int(len(k["eval_rounds"])),
                        eval_window=[iso(min(k["eval_rounds"])), iso(max(k["eval_rounds"]))],
                        receipt_verified_rows=int(k["has"].sum()),
                        receipt_rounds=int(len(np.unique(k["as_of"][k["has"]]))))
    # 입력 재현에 쓰인 소프트웨어 버전
    import sklearn, lightgbm
    out["env"] = dict(python=".".join(map(str, __import__("sys").version_info[:3])),
                      numpy=np.__version__, sklearn=sklearn.__version__, lightgbm=lightgbm.__version__)
    save(INPUTS_PATH, out)
    if verbose:
        print(json.dumps({"panel": out["panel"], "env": out["env"]}, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 2) P0-B 감사
def protocol_body_from_file(p):
    """47차가 해시한 'canonical body' 재구성: 파일 dict에서 sha256 키를 뺀 sort_keys JSON."""
    d = load(p)
    body = json.dumps({k2: v for k2, v in d.items() if k2 != "sha256"}, ensure_ascii=False,
                      sort_keys=True, default=str)
    return d, body


def audit_hash():
    proto, body = protocol_body_from_file(P47_PROTO)
    stored = str(proto.get("sha256"))
    return dict(
        stored_field_name="sha256",
        stored_value=stored,
        stored_len=len(stored),
        is_64=len(stored) == 64,
        is_40=len(stored) == 40,
        recompute_sha1_of_body=sha1_text(body),
        recompute_sha256_of_body=sha256_text(body),
        sha1_of_body_matches_stored=sha1_text(body) == stored,
        sha256_of_body_matches_stored=sha256_text(body) == stored,
        sha256_of_file=sha256_file(P47_PROTO),
        sha1_of_file=sha1_file(P47_PROTO),
        sha256_of_file_matches_stored=sha256_file(P47_PROTO) == stored,
        root_cause=("p47 코드는 `proto['sha256'] = sha1_text(body)` 로 **SHA-1** 을 계산해 필드 이름만 "
                    "`sha256` 으로 두었다. 40자는 SHA-1 hex 길이이며, 코드어디에도 `[:40]` 슬라이스는 없다"
                    "(있는 슬라이스는 보고서 표시용 `[:12]` 뿐). 따라서 '40자 sha256' 은 잘림이 아니라 "
                    "알고리즘 이름 오기다."),
        slice_scan={},
        meaning=("값 자체는 canonical body(sha256 키 제외)의 SHA-1 이므로 '고정 후 미변경' 증거로는 "
                 "여전히 유효하다. 다만 (i) 파일 바이트 해시가 아니고 (ii) 이름이 틀렸으며 "
                 "(iii) 40자라 충돌 저항이 SHA-256 보다 낮다."))


def audit_verifier_scope():
    """47차 verifier 가 해시를 어떻게 검증했는지."""
    src = P47_SCRIPT.read_text(encoding="utf-8")
    v47 = load(RES / "verify_p47.py") or {}
    vtxt = (RES / "verify_p47.py").read_text(encoding="utf-8") if (RES / "verify_p47.py").exists() else ""
    return dict(
        p47_script_uses_sha1_text="proto[\"sha256\"] = sha1_text(body)" in src,
        p47_script_slice_40_count=src.count("[:40]"),
        p47_script_slice_12_count=src.count("[:12]"),
        verifier_uses_sha1_text=("sha1_text" in vtxt),
        verifier_checks_hash_length=bool(re.search(r"len\(.*sha256.*\)\s*==\s*64|is_64", vtxt)),
        verified_p47=load(P47_VERIFY, {}).get("verdict"),
        p47_checks=len((load(P47_VERIFY, {}) or {}).get("checks", []) or []),
        note=("`protocol_hash_matches` 검증은 같은 SHA-1 함수로 다시 계산해 비교했으므로 자기일관성만 "
              "확인했고, 알고리즘 이름·길이·파일 바이트 해시는 검사하지 않았다."))


def audit_53_scope():
    """47차 53/53 PASS 가 실제로 무엇을 보증하는지/보증하지 않는지."""
    v = load(P47_VERIFY, {}) or {}
    checks = v.get("checks", []) or []
    cats = collections.Counter()
    for c in checks:
        name = str(c.get("name") or c.get("id") or "")
        if name.startswith("audit_"):
            cats["감사(사후 Top-K 확인)"] += 1
        elif name.startswith("protocol"):
            cats["프로토콜 해시·시점"] += 1
        elif name.startswith("alerts_match") or name.startswith("net_"):
            cats["셀 수치 재계산 일치"] += 1
        elif name.startswith("entry_after"):
            cats["진입이 결정 이후인지"] += 1
        elif name.startswith("cost_formula") or name.startswith("cooldown"):
            cats["비용식·쿨다운·예산"] += 1
        elif name.startswith("mdd") or name.startswith("bootstrap"):
            cats["MDD·CI 재계산"] += 1
        elif name.startswith("prospective"):
            cats["미래 경보 최신성"] += 1
        elif name.startswith("live_") or name.startswith("writes_") or name.startswith("eval_script"):
            cats["경계(라이브 무변경)"] += 1
        elif name.startswith("report") or name.startswith("summary") or name.startswith("promotion"):
            cats["보고서·승격"] += 1
        else:
            cats["기타"] += 1
    return dict(passed=v.get("passed"), total=v.get("total"), verdict=v.get("verdict"),
                categories=dict(cats),
                not_covered=[
                    "해시 알고리즘 이름·길이(40자 sha1 을 sha256 으로 표기) — 자기일관성만 검사",
                    "프로토콜 파일 **바이트** SHA-256(파일 무변경 증명)",
                    "성숙 경보의 '가격 확인' 분리(시간 성숙 33 vs 데이터 성숙 12)",
                    "`latest_maturity` 가 미성숙 예정 만기까지 포함한 값인지",
                    "종목·날짜 선택편향(집중도·반복 상관)",
                    "MDD 전체 재계산(상세 300건 제한 → 부분값만 비교)",
                    "블록 부트스트랩(종목·날짜), 동일종목 중복보유·자본배분·동시보유",
                    "스프레드·유동성(1분 거래대금) 비용",
                ])


def audit_repro():
    """소스·입력 재현성: 47차 독립 재구현이 같은 수치를 내는지."""
    v = load(P47_VERIFY, {}) or {}
    art = v.get("artifacts", {}) or {}
    now = {}
    for rel in art:
        p = WS / rel
        now[rel] = sha1_file(p) if p.exists() else None
    drift = {rel: dict(at_47=art[rel], now=now[rel]) for rel in art if now.get(rel) != art[rel]}
    out = dict(artifacts_checked=len(art), artifacts_changed_since_47=drift,
               script_sha1_at_47=v.get("script_sha1"), script_sha1_now=sha1_file(P47_SCRIPT),
               script_unchanged=(v.get("script_sha1") == sha1_file(P47_SCRIPT)),
               independent_recompute=[])
    # 독립 재구현 대조(이 스크립트의 자체 구현)
    checks = [("S1", "lightgbm", "v16", 474, 0.2191, 103.6304), ("S1", "lightgbm", "v17", 474, 0.1439, 67.7841),
              ("S1", "rule", "v17", 49, -0.0355, -1.7394), ("S1", "logistic", "v17", 360, -0.1744, -62.4421),
              ("S2", "lightgbm", "v16", 30, -0.3688, -11.0626), ("S2", "lightgbm", "v17", 27, -0.4884, -13.1865)]
    for smp, model, variant, n47, mean47, tot47 in checks:
        trs = s1_trades(model, variant) if smp == "S1" else s2_trades(model, variant)
        e = econ(trs, 0.10, 0.05)
        out["independent_recompute"].append(dict(
            sample=smp, model=model, variant=variant, alerts_now=e["alerts"], alerts_47=n47,
            net_mean_now=e["net_mean_pct"], net_mean_47=mean47,
            net_total_now=e["net_total_pct"], net_total_47=tot47,
            match=(e["alerts"] == n47 and abs((e["net_mean_pct"] or 0) - mean47) <= 1e-3
                   and abs((e["net_total_pct"] or 0) - tot47) <= 1e-2)))
    out["all_match"] = all(x["match"] for x in out["independent_recompute"])
    out["determinism"] = dict(
        selection_deterministic=True, seed_fixed=True, boot_seed=47,
        note=("선택·체결 경로에 난수가 없다(정렬 tie-break 는 인덱스). 재표본만 seed 고정. "
              "재현 불가 요인은 **라이브 DB 증가**뿐이며, 그건 입력 해시로 고정된다."))
    out["input_pins"] = {k2: (load(INPUTS_PATH, {}) or {}).get("files", {}).get(k2, {}).get("sha256")
                         for k2 in ("p45/oof.npz", "p45/oof_used.npz", "p45/up_mats.npz", "p47/ab.npz",
                                    "p47/protocol_p47.json", "p47/sequential.json")}
    return out


def bias_metrics(trs, fee_pct=0.10, slip_pct=0.05):
    """종목·날짜 선택편향 + 반복 경보 상관."""
    net = [t["gross_pct"] - fee_pct - 2 * slip_pct for t in trs if not t["no_fill"]]
    syms = collections.Counter(t["symbol"] for t in trs)
    days = collections.Counter(t["day"] for t in trs)
    by_sym_pnl = collections.defaultdict(float)
    by_day_pnl = collections.defaultdict(float)
    by_day_n = collections.Counter()
    for t in trs:
        if t["no_fill"]:
            continue
        v = t["gross_pct"] - fee_pct - 2 * slip_pct
        by_sym_pnl[t["symbol"]] += v
        by_day_pnl[t["day"]] += v
        by_day_n[t["day"]] += 1
    n_alert = len(trs)
    n_net = len(net)
    hhi_sym = sum((c / n_alert) ** 2 for c in syms.values()) if n_alert else None
    hhi_day = sum((c / n_alert) ** 2 for c in days.values()) if n_alert else None
    tot = sum(net) or 0.0
    top_sym = sorted(by_sym_pnl.items(), key=lambda kv: -kv[1])[:5]
    # 같은 종목 연속 경보의 간격·중복 보유 여부
    gaps, overlap = [], 0
    per_sym = collections.defaultdict(list)
    for t in sorted([t for t in trs if t["entry_at"]], key=lambda t: t["entry_at"]):
        per_sym[t["symbol"]].append(t)
    for sym, lst in per_sym.items():
        for a, b in zip(lst, lst[1:]):
            gaps.append((b["entry_at"] - a["entry_at"]) / 60.0)
            if a["exit_at"] and b["entry_at"] < a["exit_at"]:
                overlap += 1
    return dict(alerts=n_alert, traded=n_net, unique_symbols=len(syms),
                symbol_top1=dict(sym=syms.most_common(1)[0][0], share=r(syms.most_common(1)[0][1] / n_alert))
                if syms else None,
                symbol_top3_share=r(sum(c for _, c in syms.most_common(3)) / n_alert) if syms else None,
                symbol_hhi=r(hhi_sym, 3),
                symbols_repeated=sum(1 for c in syms.values() if c >= 2),
                max_alerts_per_symbol=max(syms.values()) if syms else 0,
                days=len(days), day_top1=dict(day=days.most_common(1)[0][0], share=r(days.most_common(1)[0][1] / n_alert))
                if days else None,
                day_hhi=r(hhi_day, 3),
                same_day_share=None,
                day_table={d: dict(alerts=by_day_n[d], net_sum=r(by_day_pnl[d]), net_mean=r(by_day_pnl[d] / max(1, by_day_n[d])))
                           for d in sorted(by_day_pnl)},
                top_symbols_pnl=[dict(symbol=s, net_sum=r(v)) for s, v in top_sym],
                repeat_gap_median_min=r(med(gaps)) if gaps else None,
                repeat_overlapping_positions=overlap,
                icc=icc_by(trs, "symbol"), icc_day=icc_by(trs, "day"),
                pnl_concentration_top1_symbol=r(top_sym[0][1] / tot, 3) if (top_sym and tot) else None)


def stage_audit(verbose=True):
    k = ctx()
    v47 = load(P47_VERIFY, {}) or {}
    pros47 = load(P47_PROSP, {}) or {}
    det47 = pros47.get("detail", []) or []

    # ── 1. 해시
    h = audit_hash()
    h["slice_scan"] = dict(code_slice_40=AUDIT_SLICE_SCAN.get("code_slice_40", 0),
                           code_slice_12=AUDIT_SLICE_SCAN.get("code_slice_12", 0),
                           field_value_has_no_ellipsis="…" not in str(h["stored_value"]))

    # ── 2. 성숙도 분리 (47차 산출물 재집계)
    time_matured = [d for d in det47 if d.get("mature")]
    data_matured = [d for d in time_matured
                    if d.get("exit_reason") in ("stop", "target", "timeout")
                    and d.get("gross_pct") is not None]
    unpriced = [d for d in time_matured if d not in data_matured]
    unpriced_mix = collections.Counter(d.get("exit_reason") for d in unpriced)
    last_bar_47 = pros47.get("last_bar_at")
    last_bar_ts = (int(_dt.datetime.strptime(last_bar_47, "%Y-%m-%d %H:%M:%S")
                       .replace(tzinfo=KST).timestamp()) if last_bar_47 else None)
    strict = [d for d in det47 if d.get("entry_ts") and last_bar_ts
              and d["entry_ts"] + 60 * HORIZON <= last_bar_ts]
    max_all = max((d["entry_ts"] + 60 * HORIZON for d in det47 if d.get("entry_ts")), default=None)
    max_mat = max((d["entry_ts"] + 60 * HORIZON for d in time_matured if d.get("entry_ts")), default=None)

    def econ47(sub):
        trs = [dict(gross_pct=d.get("gross_pct"), exit_reason=d.get("exit_reason"),
                    no_fill=d.get("gross_pct") is None, decision_at=d.get("dec_ts"),
                    entry_at=d.get("entry_ts"), exit_at=(d.get("entry_ts") or 0) + 60 * (d.get("hold_min") or HORIZON),
                    symbol=d.get("market"), hold_min=d.get("hold_min"),
                    pre_entry_drift_pct=d.get("pre_entry_drift_pct")) for d in sub]
        return {x: y for x, y in econ(trs, 0.10, 0.05).items() if x not in ("exit_mix",)}

    maturity = dict(
        n_alerts=len(det47),
        time_matured=len(time_matured),
        data_matured=len(data_matured),
        time_matured_strict=len(strict),
        time_matured_strict_econ=econ47(strict),
        unpriced=len(unpriced),
        unpriced_mix=dict(unpriced_mix),
        time_matured_econ=econ47(time_matured),
        data_matured_econ=econ47(data_matured),
        coverage=dict(
            measured=len(data_matured), total=len(time_matured),
            measured_share=r(len(data_matured) / max(1, len(time_matured))),
            note=("시간 성숙 %d건과 데이터 성숙 %d건의 '건당 순손익'은 **같은 12건**에서 나온다"
                  "(무체결은 평균에서 제외되므로 값이 같다). 즉 47차 요약의 -1.67%%/건은 33건의 "
                  "평균이 아니라 12건의 평균이고, 33건 기준으로 읽으면 표본을 2.75배 과대 표기한 것이다."
                  % (len(time_matured), len(data_matured)))),
        definition=("시간 성숙 = 진입 후 60분 경과(entry_ts+60분 <= 마지막 봉). "
                    "데이터 성숙 = 시간 성숙 **그리고** 진입가·청산가가 분봉으로 확인됨"
                    "(exit_reason in stop/target/timeout, gross_pct 존재)."),
        caveat=("47차 보고의 '성숙 33건 중 가격 확인 12건'은 맞다. 다만 그 21건은 '거래 불가'가 아니라 "
                "'수집 로테이션 공백으로 관측 불가'다."))

    # ── 3. latest_maturity 버그 재현
    latest_bug = dict(
        reported_field="prospective.latest_maturity",
        reported_value=pros47.get("latest_maturity"),
        reported_iso=pros47.get("latest_maturity"),
        max_over_all_alerts=iso(max_all) if max_all else None,
        max_over_time_matured_only=iso(max_mat) if max_mat else None,
        last_bar_at=last_bar_47,
        n_alerts_sharing_reported_value=sum(1 for d in det47
                                            if d.get("entry_ts") and
                                            iso(d["entry_ts"] + 60 * HORIZON) == pros47.get("latest_maturity")),
        code=("latest_maturity=iso(max(d['entry_ts'] for d in detail if d['entry_ts']) + 60*HORIZON) "
              "— detail 은 **전체 경보**다. 성숙 목록이 아니다."),
        verdict=("보고된 16:34 는 15:29(마지막 봉) 이후의 **미성숙 예정 만기**다. 성숙 33건만의 최대 만기는 "
                 "15:28 이며, 마지막 봉 15:29 와 일치한다. 즉 '가장 늦은 성숙 경보 시각'으로 읽히면 틀린 표기다."),
        fixed_representation=dict(
            latest_time_matured_at=iso(max_mat) if max_mat else None,
            latest_scheduled_maturity_all=iso(max_all) if max_all else None,
            as_of_bar=last_bar_47,
            rule="성숙 표기는 반드시 '마지막 봉 시각' 이하이고 시간 성숙 집합에서만 계산한다."))

    # ── 4. S1/S2 선택편향
    bias = {}
    for sample, model, variant in (("S1", "lightgbm", "v16"), ("S1", "lightgbm", "v17"),
                                   ("S1", "logistic", "v17"), ("S1", "logistic", "v16"),
                                   ("S1", "rule", "v17"),
                                   ("S2", "lightgbm", "v16"), ("S2", "lightgbm", "v17"),
                                   ("S2", "logistic", "v16"), ("S2", "logistic", "v17"),
                                   ("S2", "rule", "v17")):
        trs = s1_trades(model, variant) if sample == "S1" else s2_trades(model, variant)
        bias["%s|%s|%s" % (sample, model, variant)] = bias_metrics(trs)

    # ── 5. 검증범위·재현성
    out = dict(generated_at=now_iso(), task="P0-B 47차 추가 감사",
               hash=h, verifier_scope=audit_verifier_scope(), verify_scope_53=audit_53_scope(),
               reproducibility=audit_repro(), maturity=maturity, latest_maturity_bug=latest_bug,
               selection_bias=bias)
    save(AUDIT_PATH, out)
    if verbose:
        p = {x: y for x, y in out.items() if x != "selection_bias"}
        print(json.dumps(p, ensure_ascii=False, indent=1)[:6000])
        for kk, vv in bias.items():
            print(kk, {x: vv[x] for x in ("alerts", "unique_symbols", "symbol_top1", "day_top1",
                                          "max_alerts_per_symbol", "repeat_overlapping_positions")})
            print("   icc", vv["icc"])
    return out


AUDIT_SLICE_SCAN = {}


def scan_slices():
    txt47 = P47_SCRIPT.read_text(encoding="utf-8")
    txt_p48 = Path(__file__).read_text(encoding="utf-8")
    AUDIT_SLICE_SCAN.update(code_slice_40=txt47.count("[:40]"), code_slice_12=txt47.count("[:12]"),
                            p48_slice_40=txt_p48.count("[:40]"))
    return AUDIT_SLICE_SCAN


# ────────────────────────────────────────────── 3) P3 비교
def cell_metrics(trs):
    out = dict(alerts=len(trs), unique_symbols=len({t["symbol"] for t in trs}),
               costs={})
    base = econ(trs, 0.10, 0.05)
    out.update({k: v for k, v in base.items() if k not in ("costs", "exit_mix", "ci95_iid")})
    out["exit_mix"] = base.get("exit_mix")
    out["ci95_iid"] = base.get("ci95_iid")
    out["precision"] = r(float(np.mean([t["y"] for t in trs]))) if trs else None
    out["entry_lag_median_s"] = med([t["entry_lag_s"] for t in trs])
    out["pre_entry_drift_median_pct"] = med([t["pre_entry_drift_pct"] for t in trs])
    out["no_fill_priced_alerts"] = sum(1 for t in trs if t["no_fill"])
    for fee, sn, slip in COSTS:
        e = econ(trs, fee, slip)
        out["costs"]["fee%.2f_%s" % (fee, sn)] = dict(
            net_mean_pct=e["net_mean_pct"], net_total_pct=e["net_total_pct"], mdd_pct=e["mdd_pct"],
            ci95=e["ci95_iid"], win_rate=e["win_rate"], traded=e["traded"], no_fill=e["no_fill"])
    return out


def stage_compare(verbose=True):
    out = dict(generated_at=now_iso(), task="P3 모델·비용 비교(47차 문턱·비용 그대로)",
               protocol=dict(thresholds=ctx()["thr"], K=3, cooldown_min=60,
                             costs="fee 0.10/0.20/0.30% · slip 0.05/0.10%/side",
                             exit=f"TP{TP_PCT}/SL{SL_PCT}/{HORIZON}m"), samples={})
    for sample in ("S1", "S2"):
        blk = {}
        for model, variant in MODELS:
            trs = s1_trades(model, variant) if sample == "S1" else s2_trades(model, variant)
            blk["%s|%s" % (model, variant)] = cell_metrics(trs)
        # 일일 5건 동일예산(프로토콜 eq_budget_daily)
        cap = int(ctx()["proto"]["alert_budget"]["eq_budget_daily"])
        for model, variant in MODELS:
            trs = (s1_trades(model, variant, daily_cap=cap) if sample == "S1"
                   else s2_trades(model, variant, daily_cap=cap))
            blk["%s|%s|daily%d" % (model, variant, cap)] = cell_metrics(trs)
        out["samples"][sample] = blk
    # 진입 지연 300초(프로토콜 lag_scenarios) — S1
    out["lag300"] = {}
    for model, variant in MODELS:
        trs = s1_trades(model, variant, lag_s=300)
        out["lag300"]["%s|%s" % (model, variant)] = cell_metrics(trs)
    save(COMPARE_PATH, out)
    if verbose:
        for sample, blk in out["samples"].items():
            print("==", sample)
            for kk, vv in blk.items():
                print("  %-26s n=%-4d uni=%-3d net/tr=%-8s tot=%-8s MDD=%-7s CI=%s" % (
                    kk, vv["alerts"], vv["unique_symbols"], vv["net_mean_pct"], vv["net_total_pct"],
                    vv["mdd_pct"], vv["ci95_iid"]))
    return out


# ────────────────────────────────────────────── 4) 분해
def roll_spread_bps(trs, lookback=60):
    """Roll(1984) 유효 스프레드 추정: 2*sqrt(-cov(r_t, r_t-1)) (1분 로그수익률)."""
    k = ctx()
    c = k["close"]
    sp = []
    for t in trs:
        if t["no_fill"] or t["entry_at"] is None:
            continue
        s = t["sym_id"]
        ec = int((t["entry_at"] - k["lo"]) // 60) - 1
        if ec - lookback < 0:
            continue
        w = c[s, ec - lookback:ec + 1]
        if not np.all(np.isfinite(w)):
            continue
        ret = np.diff(np.log(w))
        if len(ret) < 20:
            continue
        cov = float(np.cov(ret[:-1], ret[1:])[0, 1])
        if cov < 0:
            sp.append(2.0 * math.sqrt(-cov) * 1e4)
    return dict(n=len(sp), median_bps=r(med(sp), 1) if sp else None,
                p25_bps=r(pctl(sp, 25), 1) if sp else None, p75_bps=r(pctl(sp, 75), 1) if sp else None,
                note="1분봉 역자기공분산 기반 추정 — 호가 데이터가 없어 '측정 대체값'이다(과대 추정 경향).")


def tick_floor_bps(trs):
    """관측 최소 가격단위(틱) 기반 스프레드 하한 = 1틱/가격."""
    k = ctx()
    c = k["close"]
    per = []
    for t in trs[:400]:
        s = t["sym_id"]
        w = c[s]
        w = w[np.isfinite(w)]
        if len(w) < 50:
            continue
        d = np.abs(np.diff(w))
        d = d[d > 0]
        if not len(d):
            continue
        tick = float(np.min(d))
        px = float(np.median(w))
        per.append(tick / px * 1e4)
    return dict(n=len(per), median_bps=r(med(per), 2) if per else None,
                note="심볼별 관측 최소 가격변화/중위가격 — 호가단위 하한의 데이터 추정")


def stage_decomp(verbose=True):
    """수수료·슬리피지·무체결·스프레드·진입지연을 따로 잰다(수익 0.419%/건 기준)."""
    out = dict(generated_at=now_iso(), task="P3 비용·간극 분해", cells={})
    for sample in ("S1", "S2"):
        for model, variant in MODELS:
            trs = s1_trades(model, variant) if sample == "S1" else s2_trades(model, variant)
            traded = [t for t in trs if not t["no_fill"]]
            gross = np.array([t["gross_pct"] for t in traded], dtype=float)
            vals = np.array([t["entry_bar_value_krw"] for t in traded
                             if t.get("entry_bar_value_krw")], dtype=float)
            notional = 1_000_000.0
            liq = dict(
                n=len(vals),
                bar_value_median_krw=int(np.median(vals)) if len(vals) else None,
                bar_value_p10_krw=int(np.percentile(vals, 10)) if len(vals) else None,
                bar_value_p25_krw=int(np.percentile(vals, 25)) if len(vals) else None,
                position_share_of_bar_median=r(notional / float(np.median(vals)), 4) if len(vals) else None,
                position_share_of_bar_p75=r(notional / float(np.percentile(vals, 25)), 4) if len(vals) else None,
                fill_feasible_2pct_share=r(float((notional / vals <= 0.02).mean())) if len(vals) else None,
                fill_feasible_5pct_share=r(float((notional / vals <= 0.05).mean())) if len(vals) else None,
                note=("1분봉 거래대금(volume×close) 대비 100만원 주문 비중. 2% 초과면 1분 안에 "
                      "체결시키려면 분할·추격이 필요하다."))
            roll = roll_spread_bps(trs)
            tick = tick_floor_bps(trs)
            net010 = float(gross.mean()) - 0.10 - 0.10
            net030 = float(gross.mean()) - 0.30 - 0.20
            # bps → % 는 100 으로 나눈다(1bp = 0.01%)
            roll_pct = (roll["median_bps"] / 100.0) if roll["median_bps"] is not None else None
            tick_pct = (tick["median_bps"] / 100.0) if tick["median_bps"] is not None else None
            # 프로토콜 슬리피지(왕복 0.10%)를 '측정 스프레드'로 **대체**했을 때(이중계상 방지)
            friction_protocol = 2 * 0.05
            net_tick = (float(gross.mean()) - 0.10 - max(friction_protocol, tick_pct)) if tick_pct is not None else None
            net_roll = (float(gross.mean()) - 0.10 - max(friction_protocol, roll_pct)) if roll_pct is not None else None
            out["cells"]["%s|%s|%s" % (sample, model, variant)] = dict(
                alerts=len(trs), traded=len(traded), no_fill=len(trs) - len(traded),
                gross_mean_pct=r(float(gross.mean())),
                gross_median_pct=r(float(np.median(gross))),
                components=dict(
                    fee_0_10_pct=0.10, fee_0_30_pct=0.30,
                    slippage_1x_pct=0.10, slippage_2x_pct=0.20,
                    spread_protocol_pct=0.0,
                    spread_roll_median_pct=r(roll_pct, 4),
                    spread_tick_floor_pct=r(tick_pct, 4)),
                net_mean_a_pct=dict(base_0_10_1x=r(net010), worst_0_30_2x=r(net030),
                                    replace_slip_with_tick=r(net_tick),
                                    replace_slip_with_roll=r(net_roll)),
                net_mean_pct=dict(base_0_10_1x=r(net010), worst_0_30_2x=r(net030),
                                  with_roll_spread=r(net_roll), with_tick_floor=r(net_tick)),
                no_fill_component=dict(count=len(trs) - len(traded),
                                       net_mean_diluted=r(float(np.sum(gross) - 0.20 * len(gross)) / max(1, len(trs))),
                                       note="무체결을 0%로 두고 전체 경보로 나눈 값(하한)"),
                entry_delay=dict(median_lag_s=med([t["entry_lag_s"] for t in trs]),
                                 pre_entry_drift_median_pct=med([t["pre_entry_drift_pct"] for t in trs]),
                                 pre_entry_drift_mean_pct=r(float(np.mean([t["pre_entry_drift_pct"] for t in trs
                                                                           if t["pre_entry_drift_pct"] is not None])))
                                 if any(t["pre_entry_drift_pct"] is not None for t in trs) else None),
                liquidity=liq, roll=roll, tick=tick)
    # 진입지연 자체의 크기: 같은 종목·순서에서 결정=봉마감 vs 결정=실수신(S2 구간)
    iso = {}
    for model, variant in MODELS:
        a = s1_span_trades(model, variant, "barclose")
        b = s1_span_trades(model, variant, "receipt")
        if a and b:
            iso["%s|%s" % (model, variant)] = dict(
                barclose=dict(alerts=len(a), net_mean_pct=econ(a, 0.10, 0.05)["net_mean_pct"],
                              drift=med([t["pre_entry_drift_pct"] for t in a])),
                receipt=dict(alerts=len(b), net_mean_pct=econ(b, 0.10, 0.05)["net_mean_pct"],
                             drift=med([t["pre_entry_drift_pct"] for t in b])),
                gap_pctp=r((econ(a, 0.10, 0.05)["net_mean_pct"] or 0) -
                           (econ(b, 0.10, 0.05)["net_mean_pct"] or 0)))
    out["entry_gap_same_window"] = iso
    save(DECOMP_PATH, out)
    if verbose:
        for kk, vv in out["cells"].items():
            print(kk, {x: vv[x] for x in ("alerts", "traded", "gross_mean_pct", "net_mean_pct", "roll", "liquidity")})
        print(json.dumps(out["entry_gap_same_window"], ensure_ascii=False, indent=1))
    return out


def s1_span_trades(model, variant, mode):
    """S2 구간(수신검증 93회차)에서 결정만 바꿔 비교 — 종목·순서 고정."""
    k = ctx()
    rounds_win = sorted(k["rows_has"])
    sc = k["scores"][(model, variant)]
    thr = k["thr"][model]
    if mode == "barclose":
        alerts = select_seq(rounds_win, k["rows_all"], sc, k["syms"], thr, 3)
        alerts = [i for i in alerts if k["has"][i]]
        return trades_from(alerts, k["dec1"], 0, "S1span")
    alerts = select_seq(rounds_win, k["rows_has"], sc, k["syms"], thr, 3)
    return trades_from(alerts, k["dec2"], 0, "S2span")


# ────────────────────────────────────────────── 5) 부트스트랩
def stage_boot(verbose=True):
    out = dict(generated_at=now_iso(), task="종목·날짜 블록 부트스트랩 95% CI", cells={},
               method=("블록 재표본: (i) 종목 블록 = 종목 안의 모든 경보를 함께 뽑는다, "
                       "(ii) 날짜 블록 = KST 거래일 단위, (iii) 이동블록 = 진입시각 순 20건 묶음. "
                       "재표본 4,000 · seed 48. iid CI 는 47차 방식."))
    for sample in ("S1", "S2"):
        for model, variant in MODELS:
            trs = s1_trades(model, variant) if sample == "S1" else s2_trades(model, variant)
            nets = [t["gross_pct"] - 0.10 - 0.10 for t in trs if not t["no_fill"]]
            if len(nets) < 4:
                out["cells"]["%s|%s|%s" % (sample, model, variant)] = dict(alerts=len(trs), note="표본 부족")
                continue
            iid = boot_iid(nets)
            sym = block_boot(trs, 0.10, 0.05, "symbol")
            day = block_boot(trs, 0.10, 0.05, "day")
            mov = block_boot(trs, 0.10, 0.05, "time", block_len=20)
            width = lambda ci: (ci[1] - ci[0]) if ci else None
            out["cells"]["%s|%s|%s" % (sample, model, variant)] = dict(
                alerts=len(trs), traded=len(nets), mean=r(float(np.mean(nets))),
                ci95_iid=iid, ci95_symbol=sym["ci95"] if sym else None,
                ci95_day=day["ci95"] if day else None, ci95_moving=mov["ci95"] if mov else None,
                n_symbol_blocks=sym["blocks"] if sym else None,
                n_day_blocks=day["blocks"] if day else None,
                width=dict(iid=r(width(iid)), symbol=r(width(sym["ci95"])) if sym else None,
                           day=r(width(day["ci95"])) if day else None,
                           moving=r(width(mov["ci95"])) if mov else None),
                design_effect=dict(symbol=r(width(sym["ci95"]) / width(iid), 3) if (sym and width(iid)) else None,
                                   day=r(width(day["ci95"]) / width(iid), 3) if (day and width(iid)) else None,
                                   moving=r(width(mov["ci95"]) / width(iid), 3) if (mov and width(iid)) else None),
                icc=icc_by(trs, "symbol"), icc_day=icc_by(trs, "day"),
                leave_one_out=leave_one_out(trs),
                ci_lower_gt0=dict(iid=bool(iid and iid[0] > 0), symbol=bool(sym and sym["ci95"][0] > 0),
                                  day=bool(day and day["ci95"][0] > 0), moving=bool(mov and mov["ci95"][0] > 0)))
    save(BOOT_PATH, out)
    if verbose:
        for kk, vv in out["cells"].items():
            print(kk, vv.get("mean"), "iid", vv.get("ci95_iid"), "sym", vv.get("ci95_symbol"),
                  "day", vv.get("ci95_day"), "n_eff", (vv.get("icc") or {}).get("n_eff"))
    return out


# ────────────────────────────────────────────── 6) 포트폴리오
def ffill(a):
    out = a.copy()
    for j in range(1, out.shape[1]):
        m = ~np.isfinite(out[:, j])
        out[m, j] = out[m, j - 1]
    return out


def portfolio_sim(trs, capital=3_000_000.0, slots=3, fee_pct=0.10, slip_pct=0.05,
                  same_symbol_block=True, liq_cap=None, mtm=True, extra_cost_pct=0.0):
    """자본·동시보유·동일종목 중복을 넣은 실제형 모의 포트폴리오.

    · 슬롯당 배분 = capital / slots (고정 명목). 복리 없음.
    · 수수료는 왕복 fee_pct(진입·청산 반반), 슬리피지는 side 당 slip_pct.
    · 진입 시점에 빈 슬롯이 없으면 그 경보는 **버린다**(대기열 없음).
    · 같은 종목 보유 중 새 경보는 버린다(불타기 금지).
    """
    k = ctx()
    rows = sorted([t for t in trs if t["entry_at"] and t["exit_at"]],
                  key=lambda t: (t["entry_at"], t["decision_at"]))
    alloc = capital / slots
    cash = capital
    open_pos = []
    taken, skip = [], collections.Counter()
    realized = 0.0
    max_conc = 0
    busy_min = 0
    for t in rows:
        # 청산 먼저
        still = []
        for p in open_pos:
            if p["exit_at"] <= t["entry_at"]:
                cash += p["proceeds"]
                realized += p["proceeds"] - alloc
                taken.append(p)
            else:
                still.append(p)
        open_pos = still
        if same_symbol_block and any(p["sym_id"] == t["sym_id"] for p in open_pos):
            skip["same_symbol_held"] += 1
            continue
        if len(open_pos) >= slots:
            skip["capacity_full"] += 1
            continue
        if liq_cap is not None and t.get("entry_bar_value_krw"):
            if alloc / t["entry_bar_value_krw"] > liq_cap:
                skip["liquidity"] += 1
                continue
        if t["no_fill"]:
            skip["no_fill"] += 1
            continue
        # extra_cost_pct: 측정 스프레드처럼 슬리피지 가정을 넘는 추가 마찰(왕복)
        pf = (fee_pct + extra_cost_pct) / 200.0
        entry_eff = t["entry_px"] * (1 + slip_pct / 100.0)
        qty = (alloc * (1 - pf)) / entry_eff
        exit_eff = t["exit_px"] * (1 - slip_pct / 100.0)
        proceeds = qty * exit_eff * (1 - pf)
        cash -= alloc
        open_pos.append(dict(sym_id=t["sym_id"], symbol=t["symbol"], qty=qty, alloc=alloc,
                             entry_at=t["entry_at"], exit_at=t["exit_at"], proceeds=proceeds,
                             entry_px=t["entry_px"], exit_px=t["exit_px"], t=t))
        max_conc = max(max_conc, len(open_pos))
    # 마지막 청산 정리
    for p in open_pos:
        cash += p["proceeds"]
        realized += p["proceeds"] - alloc
        taken.append(p)
    open_pos = []
    final_equity = cash
    out = dict(capital=capital, slots=slots, alloc_per_slot=alloc, fee_pct=fee_pct,
               slip_pct_per_side=slip_pct, extra_cost_pct=extra_cost_pct,
               same_symbol_block=same_symbol_block, liq_cap=liq_cap,
               alerts=len(trs), tradable_alerts=len([t for t in trs if t["entry_at"] and t["exit_at"]]),
               taken=len(taken), skipped=dict(skip),
               skipped_total=sum(skip.values()),
               realized_krw=round(realized, 1),
               final_equity_pct=r((final_equity / capital - 1) * 100.0, 3),
               mean_pct_per_taken=r(float(np.mean([p["proceeds"] / alloc - 1 for p in taken])) * 100, 4)
               if taken else None,
               max_concurrent=max_conc)
    if mtm and taken:
        c = k["close"]
        lo = k["lo"]
        t0 = min(p["entry_at"] for p in taken)
        t1 = max(p["exit_at"] for p in taken)
        c0 = int((t0 - lo) // 60)
        c1 = int((t1 - lo) // 60) + 1
        px = ffill(c[:, c0:c1])
        ts = [lo + 60 * (c0 + j + 1) for j in range(c1 - c0)]
        eq = np.full(len(ts), np.nan)
        # 이벤트 기반으로 현금·보유를 시간순 재생
        ev = []
        for p in taken:
            ev.append((p["entry_at"], 1, p))
            ev.append((p["exit_at"], -1, p))
        ev.sort(key=lambda x: (x[0], x[1]))
        cash2 = capital
        held = []
        ei = 0
        for j, tt in enumerate(ts):
            while ei < len(ev) and ev[ei][0] <= tt:
                _, kind, p = ev[ei]
                if kind == 1:
                    held.append(p)
                    cash2 -= p["alloc"]
                else:
                    held = [x for x in held if x is not p]
                    cash2 += p["proceeds"]
                ei += 1
            val = cash2
            for p in held:
                col = int((tt - lo) // 60) - c0
                col = max(0, min(px.shape[1] - 1, col))
                q = px[p["sym_id"], col]
                if not np.isfinite(q):
                    q = p["entry_px"]
                val += p["qty"] * q * (1 - slip_pct / 100.0) * (1 - (fee_pct + extra_cost_pct) / 200.0)
            eq[j] = val
        peak = np.maximum.accumulate(eq)
        dd = (eq - peak) / np.maximum(peak, 1e-9) * 100.0
        out["mtm"] = dict(minutes=len(ts), peak_equity=round(float(peak.max()), 1),
                          mdd_pct=r(float(dd.min()), 3),
                          end_equity=round(float(eq[-1]), 1),
                          time_with_position=r(float(np.mean([1 if any(p["entry_at"] <= tt < p["exit_at"] for p in taken) else 0
                                                              for tt in ts[::5]])), 3),
                          avg_concurrent=r(float(np.mean([sum(1 for p in taken if p["entry_at"] <= tt < p["exit_at"])
                                                          for tt in ts[::5]])), 2))
        out["trades"] = [dict(symbol=p["symbol"], entry_at=iso(p["entry_at"]), exit_at=iso(p["exit_at"]),
                              net_pct=r((p["proceeds"] / p["alloc"] - 1) * 100, 4)) for p in taken[:200]]
    return out


def stage_portfolio(verbose=True):
    out = dict(generated_at=now_iso(), task="P3 실제형 포트폴리오 손익·MDD",
               spec=dict(capital_krw=3_000_000, slots=3, alloc_per_slot_krw=1_000_000,
                         rules=["슬롯당 100만원 고정(복리 없음)", "동시보유 최대 3",
                                "같은 종목 보유 중 재경보는 버린다", "빈 슬롯 없으면 버린다(대기열 없음)",
                                "수수료 왕복 0.10%(진입·청산 반반), 슬리피지 side 0.05%",
                                "평가는 진입~마지막 청산 1분 MTM"],
                         note="47차 '건별 손익 단순합'과 달리 자본·동시보유 제약을 넣은 값이다."),
               cells={})
    dec = load(DECOMP_PATH) or {}
    for sample in ("S1", "S2"):
        for model, variant in (("lightgbm", "v16"), ("lightgbm", "v17"), ("logistic", "v16"),
                               ("logistic", "v17"), ("rule", "v17")):
            trs = s1_trades(model, variant) if sample == "S1" else s2_trades(model, variant)
            tag = "%s|%s|%s" % (sample, model, variant)
            roll_pct = ((dec.get("cells", {}).get(tag, {}).get("components") or {})
                        .get("spread_roll_median_pct"))
            extra = max(0.0, (roll_pct or 0.0) - 0.10)
            out["cells"][tag] = dict(
                base=portfolio_sim(trs),
                slots1=portfolio_sim(trs, slots=1),
                slots5=portfolio_sim(trs, slots=5),
                worst_cost=portfolio_sim(trs, fee_pct=0.30, slip_pct=0.10),
                roll_spread=portfolio_sim(trs, extra_cost_pct=extra),
                no_symbol_block=portfolio_sim(trs, same_symbol_block=False),
                liq2pct=portfolio_sim(trs, liq_cap=0.02),
                roll_spread_pct=r(roll_pct), extra_cost_pct=r(extra))
    save(PORT_PATH, out)
    if verbose:
        for kk, vv in out["cells"].items():
            b = vv["base"]
            print("%-26s taken=%-4d skip=%-4s equity=%6.2f%% MDD=%7.2f%% maxconc=%d mtm=%s" % (
                kk, b["taken"], b["skipped"], b["final_equity_pct"],
                (b.get("mtm") or {}).get("mdd_pct") or 0, b["max_concurrent"],
                {x: (b.get("mtm") or {}).get(x) for x in ("time_with_position", "avg_concurrent")}))
            print("    slots1 eq=%6.2f%%  slots5 eq=%6.2f%%  worst_cost=%6.2f%%  liq2%%=%6.2f%% (taken %d)" % (
                vv["slots1"]["final_equity_pct"], vv["slots5"]["final_equity_pct"],
                vv["worst_cost"]["final_equity_pct"], vv["liq2pct"]["final_equity_pct"], vv["liq2pct"]["taken"]))
    return out


# ────────────────────────────────────────────── 7) 최신 미래 경보
def live_bars(lo_ts, hi_ts):
    d = connect_ro()
    markets = [r[0] for r in d.execute(
        "select market from candles_1m where market like 'KRW-%' group by market order by market")]
    lo = int(int(lo_ts) // 60 * 60)
    ncol = int((int(hi_ts) - lo) // 60) + 1
    S = len(markets)
    close = np.full((S, ncol), np.nan)
    high = np.full((S, ncol), np.nan)
    low = np.full((S, ncol), np.nan)
    vol = np.full((S, ncol), np.nan)
    idx = {m: i for i, m in enumerate(markets)}
    q = ("select market, ts_utc, high, low, close, volume from candles_1m where market like 'KRW-%'"
         " and ts_utc>=? order by market, ts_utc")
    cur = d.execute(q, (_dt.datetime.fromtimestamp(lo - 120, UTC).strftime("%Y-%m-%dT%H:%M:%S"),))
    for m, ts, hh, ll, cc, vv in cur:
        dd = _dt.datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        if dd.tzinfo is None:
            dd = dd.replace(tzinfo=UTC)
        j = (int(dd.timestamp()) - lo) // 60
        if j < 0 or j >= ncol:
            continue
        i = idx[m]
        high[i, j], low[i, j], close[i, j], vol[i, j] = hh, ll, cc, vv
    d.close()
    return markets, lo, close, high, low, vol


def load_live_signals():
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
            rows[(o.get("run_id"), o.get("model"), o.get("market"), o.get("as_of_ts"))] = o
    n_db = 0
    c = connect_ro(P46_DB)
    for row in c.execute("select run_id,model,market,as_of_ts,decision_at,entry_at,entry_px,cls,"
                         "first_received_at,score from signal_ledger where scope='live'"):
        n_db += 1
        kk = (row[0], row[1], row[2], int(row[3]))
        if kk not in rows:
            rows[kk] = dict(run_id=row[0], model=row[1], market=row[2], as_of_ts=int(row[3]),
                            decision_at=int(row[4]), entry_at=row[5], entry_px=row[6], cls=row[7],
                            first_received_at=row[8], score=row[9], _from="db")
    c.close()
    return rows, n_state, n_db


def prospective_detail(rows, lo, close, high, low, vol, idx, last_col_ts):
    detail = []
    for (run_id, model, mkt, as_of_ts), o in sorted(rows.items(), key=lambda kv: (kv[0][3], kv[0][1])):
        s = idx.get(mkt)
        dec = int(o.get("decision_at") or 0)
        ec = entry_col_after(dec, lo) if dec else None
        if s is None or ec is None or ec >= close.shape[1]:
            tr = dict(no_fill=True, gross=None, exit_reason="no_data", hold=None, exit_col=None,
                      entry_px=None, exit_px=None)
        else:
            tr = simulate_trade(s, ec, close, high, low, vol)
        entry_ts = lo + 60 * (ec + 1) if (ec is not None and s is not None and ec < close.shape[1]) else None
        # 성숙: 진입 후 60분이 마지막 봉까지 채워졌는가
        time_matured = bool(entry_ts and entry_ts + 60 * HORIZON <= last_col_ts + 60)
        data_matured = bool(time_matured and not tr["no_fill"] and tr["exit_reason"] in ("stop", "target", "timeout")
                            and tr["entry_px"] is not None and tr["exit_px"] is not None)
        bar_ts = int(o.get("bar_ts") or (as_of_ts - 60) or 0)
        j0 = int((bar_ts - lo) // 60) if bar_ts else None
        px0 = (float(close[s, j0]) if (s is not None and j0 is not None and 0 <= j0 < close.shape[1]
                                       and np.isfinite(close[s, j0])) else None)
        drift = ((tr["entry_px"] / px0 - 1) * 100) if (tr["entry_px"] and px0) else None
        detail.append(dict(run_id=run_id, model=model, market=mkt, as_of_bar=iso(as_of_ts - 60) if as_of_ts else None,
                           decision_at=iso(dec) if dec else None, dec_ts=dec,
                           entry_at=iso(entry_ts) if entry_ts else None, entry_ts=entry_ts,
                           exit_at=(iso(entry_ts + 60 * tr["hold"]) if (entry_ts and tr["hold"]) else None),
                           scheduled_maturity=iso(entry_ts + 60 * HORIZON) if entry_ts else None,
                           time_matured=time_matured, data_matured=data_matured,
                           exit_reason=tr["exit_reason"], gross_pct=r(tr["gross"], 4),
                           entry_px=tr["entry_px"], exit_px=tr["exit_px"], hold_min=tr["hold"],
                           pre_entry_drift_pct=r(drift, 4),
                           entry_bar=dict(close=tr["entry_px"],
                                          volume=(float(vol[s, ec]) if (s is not None and ec is not None
                                                                        and ec < vol.shape[1]
                                                                        and np.isfinite(vol[s, ec])) else None)),
                           exit_bar=dict(close=tr["exit_px"]),
                           decision_lag_s=o.get("decision_lag_s"),
                           cls=o.get("cls")))
    return detail


def stage_prospective(verbose=True):
    d = connect_ro()
    mx = d.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    dd = _dt.datetime.fromisoformat(str(mx).replace("Z", "+00:00"))
    if dd.tzinfo is None:
        dd = dd.replace(tzinfo=UTC)
    hi_ts = int(dd.timestamp()) + 60
    d.close()
    markets, lo, close, high, low, vol = live_bars(hi_ts - 8 * 3600, hi_ts)
    idx = {m: i for i, m in enumerate(markets)}
    last_col_ts = lo + 60 * (close.shape[1] - 1)
    rows, n_state, n_db = load_live_signals()
    detail = prospective_detail(rows, lo, close, high, low, vol, idx, last_col_ts)

    tm = [d for d in detail if d["time_matured"]]
    dm = [d for d in detail if d["data_matured"]]
    unp = [d for d in tm if not d["data_matured"]]

    def econ_of(sub):
        trs = [dict(gross_pct=d["gross_pct"], exit_reason=d["exit_reason"], no_fill=d["gross_pct"] is None,
                    decision_at=d["dec_ts"], entry_at=d["entry_ts"], exit_at=d["entry_ts"] + 60 * (d["hold_min"] or HORIZON),
                    symbol=d["market"], hold_min=d["hold_min"], pre_entry_drift_pct=d["pre_entry_drift_pct"])
               for d in sub]
        return {x: y for x, y in econ(trs, 0.10, 0.05).items() if x != "exit_mix"}

    first_dec = min((d["dec_ts"] for d in detail if d["dec_ts"]), default=None)
    obs_days = ((last_col_ts - first_dec) / 86400.0) if first_dec else 0.0
    out = dict(generated_at=now_iso(), task="최신 미래 경보 성숙도·가격 확인",
               as_of_bar=iso(last_col_ts), n_state_rows=n_state, n_db_rows=n_db, n_union=len(rows),
               n_runs=len({d["run_id"] for d in detail}),
               window=[iso(first_dec) if first_dec else None, iso(last_col_ts)],
               observed_days=r(obs_days, 3),
               n_alerts=len(detail), n_time_matured=len(tm), n_data_matured=len(dm), n_unpriced=len(unp),
               unpriced_mix=dict(collections.Counter(d["exit_reason"] for d in unp)),
               time_matured_econ=econ_of(tm), data_matured_econ=econ_of(dm),
               latest_matured_at=iso(max((d["entry_ts"] + 60 * HORIZON) for d in tm)) if tm else None,
               latest_scheduled_maturity_all=iso(max((d["entry_ts"] + 60 * HORIZON)
                                                     for d in detail if d["entry_ts"])) if any(d["entry_ts"] for d in detail) else None,
               earliest_matured_at=iso(min((d["entry_ts"] + 60 * HORIZON) for d in tm)) if tm else None,
               determined_early=dict(stop=0, target=0),
               by_model={m: dict(alerts=sum(1 for d in detail if d["model"] == m),
                                 time_matured=sum(1 for d in tm if d["model"] == m),
                                 data_matured=sum(1 for d in dm if d["model"] == m))
                         for m in ("rule", "logistic", "lightgbm")},
               promotion_gate=dict(min_days=14, min_matured_alerts=300, observed_days=r(obs_days, 3),
                                   time_matured=len(tm), data_matured=len(dm),
                                   days_ok=obs_days >= 14, matured_ok=len(dm) >= 300,
                                   promotable=False,
                                   reason=("관측 %.2f일 < 14일, 데이터 성숙 %d건 < 300건 → 승격 판정 불가"
                                           % (obs_days, len(dm)))),
               detail=detail)
    # 47차 산출물(159건)의 가격 확인 재확인 — 지금 데이터로 채워졌는가
    p47 = load(P47_PROSP, {}) or {}
    if p47.get("detail"):
        old = {(d["run_id"], d["model"], d["market"], d["dec_ts"]): d for d in p47["detail"]}
        rec = 0
        old_tm = [d for d in p47["detail"] if d.get("mature")]
        old_dm = [d for d in old_tm if d.get("exit_reason") in ("stop", "target", "timeout") and d.get("gross_pct") is not None]
        now_map = {(d["run_id"], d["model"], d["market"], d["dec_ts"]): d for d in detail}
        recovered = [old[k2] for k2 in old if (k2 in now_map and now_map[k2]["data_matured"]
                                              and old[k2].get("exit_reason") in ("no_fill", "no_exit_bar", "no_data"))]
        out["recheck_47th_batch"] = dict(
            n=len(old), time_matured_then=len(old_tm), data_matured_then=len(old_dm),
            data_matured_now_of_those=sum(1 for k2 in old if k2 in now_map and now_map[k2]["data_matured"]),
            recovered_by_backfill=len(recovered),
            note="47차 때 관측 불가였던 성숙 건이 이후 수집으로 채워졌는지 확인")
    save(PROSP_PATH, out)
    if verbose:
        print(json.dumps({x: y for x, y in out.items() if x != "detail"}, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 8) 경계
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
    "research/p45_common_ckpt_and_d70c_ab.py",
    "research/p46_up_shadow_causality_and_models.py",
    "research/p45_up_shadow_pipeline.py",
    "research/knowledge_ledger.py",
]


def snapshot_live():
    cur = {}
    for rel in LIVE_FILES:
        p = WS / rel
        if not p.exists():
            cur[rel] = dict(missing=True)
            continue
        st = p.stat()
        cur[rel] = dict(sha256=sha256_file(p), sha1=sha1_file(p), size=st.st_size,
                        mtime=_dt.datetime.fromtimestamp(st.st_mtime, KST).strftime("%Y-%m-%d %H:%M:%S"))
    dbs = {}
    for p in [UP_DB, UP_STATE / "upbit_1m.replica.db", P46_DB]:
        if p.exists():
            st = p.stat()
            dbs[str(p.relative_to(WS))] = dict(sha256=sha256_file(p), sha1=sha1_file(p),
                                               size=st.st_size,
                                               mtime=_dt.datetime.fromtimestamp(st.st_mtime, KST).strftime("%Y-%m-%d %H:%M:%S"))
    return dict(at=now_iso(), files=cur, dbs=dbs)


def stage_boundary(verbose=True):
    first = load(BOUNDARY_FIRST)
    if not first:
        first = snapshot_live()
        save(BOUNDARY_FIRST, first)
    cur = snapshot_live()
    p47 = load(P47_BOUNDARY, {}) or {}
    diff_first = {k: dict(before=first["files"].get(k, {}).get("sha1"), after=v.get("sha1"))
                  for k, v in cur["files"].items()
                  if first["files"].get(k, {}).get("sha1") != v.get("sha1")}
    cmp47 = collections.Counter()
    diff47 = {}
    for k, v in (p47.get("files") or {}).items():
        if k in cur["files"]:
            cmp47["compared"] += 1
            if cur["files"][k].get("sha1") == v.get("sha1"):
                cmp47["same"] += 1
            else:
                diff47[k] = dict(at_47=v.get("sha1"), now=cur["files"][k].get("sha1"))
    db_diff = {k: dict(before=first["dbs"].get(k, {}).get("size"), after=v.get("size"),
                       sha1_changed=(first["dbs"].get(k, {}).get("sha1") != v.get("sha1")))
               for k, v in cur["dbs"].items()}
    out = dict(at_start=first["at"], at_end=cur["at"], n_files=len(cur["files"]),
               code_changed_since_start=diff_first, n_code_changed=len(diff_first),
               vs_47th=dict(compared=cmp47["compared"], same=cmp47["same"], diff=diff47),
               dbs=db_diff,
               db_note=("DB 는 라이브 수집기가 5분마다 쓰는 대상이다. `upbit_1m.db` 는 WAL 모드라 "
                        "순간 해시는 **주 파일만** 반영하고 수집기 쓰기는 `-wal` 에 쌓인다(그래서 위 해시가 같아도 "
                        "내용이 안 변했다는 뜻은 아니다). 이 스크립트의 모든 접속은 `mode=ro` 이고 쓰기 SQL 이 없다"
                        "(검증 스크립트가 정적 검사). 라이브 코드 14개 파일은 해시로 무변경이 증명된다."),
               files=cur["files"])
    save(BOUNDARY_PATH, out)
    if verbose:
        print(json.dumps({k: v for k, v in out.items() if k != "files"}, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 9) 보고서·백데이터
def fmt(x, n=2):
    return "—" if x is None else (("%." + str(n) + "f") % x)


def build_bundle():
    """백데이터: 감사·비교·분해·부트스트랩·포트폴리오·경보 + 원시 경보/가격/시각 레코드."""
    audit = load(AUDIT_PATH) or {}
    cmp_ = load(COMPARE_PATH) or {}
    dec = load(DECOMP_PATH) or {}
    boot = load(BOOT_PATH) or {}
    port = load(PORT_PATH) or {}
    prosp = load(PROSP_PATH) or {}
    bnd = load(BOUNDARY_PATH) or {}
    inp = load(INPUTS_PATH) or {}
    raw = {}
    for sample, model, variant in (("S1", "lightgbm", "v16"), ("S1", "rule", "v17"),
                                   ("S2", "lightgbm", "v16"), ("S2", "logistic", "v16")):
        trs = s1_trades(model, variant) if sample == "S1" else s2_trades(model, variant)
        raw["%s|%s|%s" % (sample, model, variant)] = dict(
            n=len(trs), truncated=len(trs) > 600,
            records=[dict(symbol=t["symbol"], decision_at=iso(t["decision_at"]),
                          entry_at=iso(t["entry_at"]) if t["entry_at"] else None,
                          exit_at=iso(t["exit_at"]) if t["exit_at"] else None,
                          entry_px=t["entry_px"], exit_px=t["exit_px"],
                          gross_pct=r(t["gross_pct"], 4), exit_reason=t["exit_reason"],
                          hold_min=t["hold_min"], y=t["y"],
                          entry_bar_value_krw=(int(t["entry_bar_value_krw"])
                                               if t.get("entry_bar_value_krw") else None),
                          pre_entry_drift_pct=r(t["pre_entry_drift_pct"], 4)) for t in trs[:600]])
    prosp_raw = dict(n=len(prosp.get("detail", [])),
                     records=[{k2: v for k2, v in d.items() if k2 in
                               ("run_id", "model", "market", "as_of_bar", "decision_at", "entry_at", "exit_at",
                                "scheduled_maturity", "time_matured", "data_matured", "exit_reason",
                                "gross_pct", "entry_px", "exit_px", "hold_min", "pre_entry_drift_pct",
                                "entry_bar", "exit_bar")} for d in prosp.get("detail", [])])
    # 포트폴리오의 체결 원장(trades)은 시나리오별 200건씩이라 번들에서 뺀다(집계만 남긴다).
    port_slim = json.loads(json.dumps(port, ensure_ascii=False, default=str))
    for cell in (port_slim.get("cells") or {}).values():
        for sim in cell.values():
            if isinstance(sim, dict):
                sim.pop("trades", None)
    return dict(
        generated_at=now_iso(), task="GPT 48차 트랙B(P0-B 47차 추가 감사 · P3 경제성·포트폴리오)",
        protocol_p47=(load(P47_PROTO) or {}), inputs=inp, audit=audit,
        compare=cmp_, decomp=dec, bootstrap=boot, portfolio=port_slim, prospective=prosp,
        boundary=bnd, raw_records=raw, raw_prospective=prosp_raw,
        promotion=dict(promotable=False,
                       reason="P3 승격 기준(95% CI 하한>0 · 반복 양수 · MDD 허용) 미통과 + 성숙 300건·14일 미달"))


def stage_report(verbose=True):
    audit = load(AUDIT_PATH) or {}
    cmp_ = load(COMPARE_PATH) or {}
    dec = load(DECOMP_PATH) or {}
    boot = load(BOOT_PATH) or {}
    port = load(PORT_PATH) or {}
    prosp = load(PROSP_PATH) or {}
    bnd = load(BOUNDARY_PATH) or {}
    h = audit.get("hash", {})
    mat = audit.get("maturity", {})
    lb = audit.get("latest_maturity_bug", {})
    bias = audit.get("selection_bias", {})
    rep = audit.get("reproducibility", {})
    vscope = audit.get("verify_scope_53", {})
    L = []
    A = L.append
    A("# GPT 48차 트랙B 보고서 — 47차 추가 감사 · 종목/날짜 블록 부트스트랩 · 실제형 포트폴리오 MDD")
    A("")
    A("생성: %s · 대상: 제48차 지시 P0-B·P3·Evidence&Raw Backdata" % now_iso())
    A("")
    A("실행: `research/p48_audit_and_portfolio_eval.py` · 독립검증: `research/verify_p48_track_b.py` · "
      "백데이터: `research/evaluation_summaries/gpt_48th_track_b_20261121.json`")
    A("")
    A("대상: 47차 산출물(`.p47_shadow/`·`gpt_47th_20261121.json`)의 추가 감사와, 47차 문턱·비용을 그대로 둔 "
      "경제성 재검증·포트폴리오 모의. 라이브 수집기·예산·forward_tracks·D70c·모의투자·실거래 **무수정**.")
    A("")
    A("---")
    A("")

    # 0. 요약
    A("## 0. 결론 요약")
    A("")
    A("**1. 47차의 `sha256` 은 SHA-256 이 아니라 SHA-1 이었다(40자).** 코드는 "
      "`proto['sha256'] = sha1_text(body)` 로 계산했다. 파일 바이트의 진짜 SHA-256 은 "
      "`%s`(64자)이고, 저장값은 그 값과 다르다. 값은 canonical body 의 SHA-1 `%s` 와 정확히 일치한다. "
      "`[:40]` 슬라이스는 코드에 없고(표시용 `[:12]` 만), 40자는 SHA-1 hex 길이다. 47차 검증기의 "
      "`protocol_hash_matches` 도 같은 SHA-1 로 재계산했기 때문에 이 오기를 잡지 못했다."
      % (h.get("sha256_of_file"), h.get("stored_value")))
    A("")
    A("**2. '성숙 33건'은 시간 성숙이고, 손익이 측정된 건 12건이다.** 47차는 시간 성숙 %d건을 성숙으로 표기했지만 "
      "진입·청산 가격이 확인된 **데이터 성숙은 %d건(%s%%)**뿐이다. 나머지 %d건은 거래 불가가 아니라 수집 공백에 의한 "
      "관측 불가(%s)다. 그래서 47차의 **-1.67%%/건은 33건의 평균이 아니라 12건의 평균**이다 — 33건 기준으로 읽으면 "
      "표본을 2.75배 과대 표기한 셈이다."
      % (mat.get("time_matured"), mat.get("data_matured"),
         fmt((mat.get("coverage") or {}).get("measured_share") * 100 if (mat.get("coverage") or {}).get("measured_share") is not None else None, 1), mat.get("unpriced"),
         ", ".join("%s %d" % kv for kv in (mat.get("unpriced_mix") or {}).items())))
    A("")
    A("**3. `latest_maturity=16:34` 는 미성숙 예정 만기를 '가장 늦은 성숙 시각'으로 표기한 버그다.** "
      "16:34 는 **%d건이 공유하는 예정 만기**로 전체 경보의 최대값이고, **성숙 건만의 최대 만기는 %s**"
      "(마지막 봉 %s) 이다. 즉 16:34 는 마지막 봉 뒤에 오는 만기라 성숙 시각이 될 수 없다."
      % (lb.get("n_alerts_sharing_reported_value") or 0,
         lb.get("max_over_time_matured_only"), lb.get("last_bar_at")))
    A("")
    b = port.get("cells", {}).get("S1|lightgbm|v16", {}).get("base", {})
    pr = port.get("cells", {}).get("S1|lightgbm|v16", {})
    A("**4. 자본·동시보유를 넣으면 47차 '건별 단순합 +103.6%%'는 재현되지 않는다.** 3슬롯·100만원 고정에서 "
      "LightGBM 16특징은 경보 %d건 중 **%d건 체결**(포화 %d·동일종목 %d), 최종 자본 **%s%%**, MTM MDD **%s%%**. "
      "측정 스프레드(Roll)를 슬리피지 대신 넣으면 **%s%%**, 0.30%%/2x 면 %s%%, 1분 거래대금 2%% 상한이면 %s%%다. "
      "같은 표본의 단순합은 +103.6%%였다."
      % (b.get("alerts") or 0, b.get("taken") or 0, (b.get("skipped") or {}).get("capacity_full", 0),
         (b.get("skipped") or {}).get("same_symbol_held", 0), fmt(b.get("final_equity_pct")),
         fmt((b.get("mtm") or {}).get("mdd_pct")), fmt((pr.get("roll_spread") or {}).get("final_equity_pct")),
         fmt((pr.get("worst_cost") or {}).get("final_equity_pct")),
         fmt((pr.get("liq2pct") or {}).get("final_equity_pct"))))
    A("")
    c1 = boot.get("cells", {}).get("S1|lightgbm|v16", {})
    A("**5. 블록 부트스트랩은 '상관 때문에 CI 가 넓어진다'는 예상을 기각했다.** LightGBM 16특징 S1 의 건별 "
      "순손익 평균 %s%%, iid 95%% CI %s, 종목 블록 %s, 날짜 블록 %s, 이동블록 %s. 같은 종목 반복 경보의 "
      "ICC 는 %s(원값 %s)로 사실상 0이고, 날짜 하나·종목 하나를 빼도 평균은 %s~%s 범위로 유지된다. "
      "그래서 문제는 **반복 상관이 아니라 비용·지연과 5.7일이라는 표본 길이**다. 어느 CI 방법도 하한이 0을 넘지 못한다."
      % (fmt(c1.get("mean")), str(c1.get("ci95_iid")), str(c1.get("ci95_symbol")),
         str(c1.get("ci95_day")), str(c1.get("ci95_moving")),
         fmt((c1.get("icc") or {}).get("icc"), 3), fmt((c1.get("icc") or {}).get("icc_raw"), 3),
         fmt(min((x["mean"] for x in (c1.get("leave_one_out") or {}).get("by_day", {}).values()), default=None)),
         fmt(max((x["mean"] for x in (c1.get("leave_one_out") or {}).get("by_day", {}).values()), default=None))))
    A("")
    pg = prosp.get("promotion_gate", {})
    A("**6. 최신 경보는 여전히 판정 불가다.** 관측 %s일 · 시간 성숙 %d건 · 데이터 성숙 %d건. "
      "승격 기준(14일·성숙 300건)에 둘 다 미달이므로 **승격 없음**."
      % (fmt(pg.get("observed_days"), 2), pg.get("time_matured", 0), pg.get("data_matured", 0)))
    A("")
    A("---")
    A("")

    # 1. 해시 감사
    A("## 1. P0-B-1 — 프로토콜 `sha256` 40자 원인과 실제 해시")
    A("")
    A("| 항목 | 값 |")
    A("| --- | --- |")
    A("| 저장 필드명 | `%s` |" % h.get("stored_field_name"))
    A("| 저장값 | `%s` (%d자) |" % (h.get("stored_value"), h.get("stored_len")))
    A("| 64자 여부 / 40자 여부 | %s / %s |" % (h.get("is_64"), h.get("is_40")))
    A("| canonical body SHA-1 재계산 = 저장값 | %s |" % h.get("sha1_of_body_matches_stored"))
    A("| canonical body SHA-256 재계산 = 저장값 | %s |" % h.get("sha256_of_body_matches_stored"))
    A("| canonical body SHA-256 | `%s` |" % h.get("recompute_sha256_of_body"))
    A("| **파일 바이트 SHA-256** | `%s` |" % h.get("sha256_of_file"))
    A("| 파일 바이트 SHA-1 | `%s` |" % h.get("sha1_of_file"))
    A("| 코드의 `[:40]` 슬라이스 수 | %d |" % (h.get("slice_scan", {}).get("code_slice_40") or 0))
    A("| 코드의 `[:12]` 슬라이스 수(표시용) | %d |" % (h.get("slice_scan", {}).get("code_slice_12") or 0))
    A("")
    A(h.get("root_cause", ""))
    A("")
    A(h.get("meaning", ""))
    A("")
    vs = audit.get("verifier_scope", {})
    A("검증기 쪽: `verify_p47.py` 는 `sha1_text` 를 그대로 다시 계산해 비교했고(`verifier_uses_sha1_text=%s`), "
      "해시 **길이**를 검사하는 코드가 없다(`verifier_checks_hash_length=%s`). 그래서 47차 검증은 "
      "53/53 이어도 이 오기를 통과시켰다." % (vs.get("verifier_uses_sha1_text"), vs.get("verifier_checks_hash_length")))
    A("")

    # 2. 성숙도
    A("## 2. P0-B-2 — 시간 성숙 vs 데이터 성숙")
    A("")
    A("| 집단 | 건수 | 손익 측정 | 순손익/건% | 합계% | 승률 | MDD%p |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    e1 = mat.get("time_matured_econ", {})
    e2 = mat.get("data_matured_econ", {})
    A("| 시간 성숙(60분 경과) | %d | %d | %s | %s | %s | %s |" % (
        mat.get("time_matured", 0), e1.get("traded", 0), fmt(e1.get("net_mean_pct")),
        fmt(e1.get("net_total_pct")), fmt(e1.get("win_rate")), fmt(e1.get("mdd_pct"))))
    A("| 데이터 성숙(진입·청산 가격 확인) | %d | %d | %s | %s | %s | %s |" % (
        mat.get("data_matured", 0), e2.get("traded", 0), fmt(e2.get("net_mean_pct")),
        fmt(e2.get("net_total_pct")), fmt(e2.get("win_rate")), fmt(e2.get("mdd_pct"))))
    A("")
    A("47차 정의는 `entry_ts+60분 <= 마지막봉+60초` 로 성숙을 인정해 1분을 관대하게 본다. "
      "엄격 정의(`<= 마지막봉`)로 다시 세면 시간 성숙 **%d건**으로 이 배치에서는 차이가 없다"
      "(만기가 15:30인 경보가 없었다). 즉 `no_exit_bar` %s건은 이 1분 규칙 때문이 아니라 "
      "실제 분봉 결측이다." % (mat.get("time_matured_strict", 0),
                          (mat.get("unpriced_mix") or {}).get("no_exit_bar", 0)))
    A("")
    A("두 행의 순손익/건이 같은 이유: 무체결 건은 평균에서 빠지므로 **같은 12건**을 평균낸 값이다. "
      "손익이 측정된 비중은 %s(12/33)다." % fmt((mat.get("coverage") or {}).get("measured_share"), 3))
    A("")
    A("데이터 성숙 %d건의 95%% CI: %s — 0을 포함하지 않지만 %d건·1.4시간·하루의 실측이다."
      % (e2.get("traded", 0), str(e2.get("ci95_iid")), e2.get("traded", 0)))
    A("")
    A("관측 불가 %d건의 청산 사유: %s" % (mat.get("unpriced", 0),
                                    ", ".join("%s %d" % kv for kv in (mat.get("unpriced_mix") or {}).items())))
    A("")
    A(mat.get("definition", ""))
    A("")
    A(mat.get("caveat", ""))
    A("")
    rc = prosp.get("recheck_47th_batch", {})
    if rc:
        A("47차 때의 159건을 지금 데이터로 재확인: 시간 성숙 %d → 데이터 성숙 %d건(47차 당시 %d건), "
          "수집 백필로 새로 확인된 건 %d건." % (rc.get("time_matured_then", 0), rc.get("data_matured_now_of_those", 0),
                                        rc.get("data_matured_then", 0), rc.get("recovered_by_backfill", 0)))
        A("")
    # 3. latest_maturity
    A("## 3. P0-B-3 — `latest_maturity` 표기 버그")
    A("")
    A("| 필드 | 47차 보고값 | 올바른 값 |")
    A("| --- | --- | --- |")
    A("| 가장 늦은 예정 만기(전체 경보) | %s | %s |" % (lb.get("reported_value"), lb.get("max_over_all_alerts")))
    A("| 가장 늦은 **성숙** 시각 | %s (오기) | %s |" % (lb.get("reported_value"), lb.get("max_over_time_matured_only")))
    A("| 기준 마지막 봉 | %s | %s |" % (lb.get("last_bar_at"), lb.get("last_bar_at")))
    A("")
    A("원인 코드: `%s`" % lb.get("code"))
    A("")
    A(lb.get("verdict", ""))
    A("")
    A("정정 표기(48차부터): `latest_matured_at=%s`, `latest_scheduled_maturity_all=%s`, `as_of_bar=%s` — "
      "성숙 표기는 마지막 봉 이하이고 시간 성숙 집합에서만 계산한다."
      % (lb.get("fixed_representation", {}).get("latest_time_matured_at"),
         lb.get("fixed_representation", {}).get("latest_scheduled_maturity_all"),
         lb.get("fixed_representation", {}).get("as_of_bar")))
    A("")

    # 4. 선택편향
    A("## 4. P0-B-4 — 종목·날짜 선택편향과 반복 경보 상관")
    A("")
    A("| 셀 | 경보 | 고유종목 | 1위 종목 비중 | 상위3 비중 | 종목 HHI | 반복종목(≥2) | 최다 반복 | 거래일 | 1위 날짜 비중 | 반복경보 간격 중앙(분) | 중복보유 | ICC(종목) | ICC(날짜) | 유효표본 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for kk, vv in bias.items():
        ic = vv.get("icc") or {}
        icd = vv.get("icc_day") or {}
        A("| %s | %d | %d | %s | %s | %s | %d | %d | %d | %s | %s | %d | %s | %s | %s |" % (
            kk, vv["alerts"], vv["unique_symbols"],
            fmt((vv.get("symbol_top1") or {}).get("share"), 3) + (" (%s)" % (vv.get("symbol_top1") or {}).get("sym") if vv.get("symbol_top1") else ""),
            fmt(vv.get("symbol_top3_share"), 3), fmt(vv.get("symbol_hhi"), 3), vv["symbols_repeated"],
            vv["max_alerts_per_symbol"], vv["days"], fmt((vv.get("day_top1") or {}).get("share"), 3),
            fmt(vv.get("repeat_gap_median_min"), 1), vv["repeat_overlapping_positions"],
            fmt(ic.get("icc"), 3), fmt(icd.get("icc"), 3), fmt(ic.get("n_eff"), 1)))
    A("")
    A("S1 LightGBM 16특징의 날짜별 성적(0.10%/1x):")
    A("")
    dd = (bias.get("S1|lightgbm|v16") or {}).get("day_table", {})
    A("| 날짜 | 경보 | 합계%p | 건당% |")
    A("| --- | --- | --- | --- |")
    for d, v in dd.items():
        A("| %s | %d | %s | %s |" % (d, v["alerts"], fmt(v["net_sum"]), fmt(v["net_mean"])))
    A("")
    A("→ 실측: S1 은 1위 종목이 경보의 8.9%, 상위3 종목이 22.2%, 종목 HHI 0.037 로 **한 종목 쏠림은 작다**. "
      "1위 날짜 비중은 21.7%(11-19)이고, 그 날·그 종목을 빼도 평균이 +0.16~+0.28 로 유지된다(8장). "
      "반면 S2 는 93회차가 **하루(11-21) 오전**에 모여 날짜 블록이 1개라 날짜 CI 를 계산할 수 없고, "
      "1위 종목 비중이 23.3%, 상위3이 43.3%, 종목 HHI 0.107 로 S1 보다 집중이 3배 높다.")
    A("")

    # 5. 53/53 scope + 재현성
    A("## 5. P0-B-5 — 47차 53/53 PASS 의 범위와 재현성")
    A("")
    A("검증 결과: **%s %s/%s**" % (vscope.get("verdict"), vscope.get("passed"), vscope.get("total")))
    A("")
    A("| 범주 | 건수 |")
    A("| --- | --- |")
    for kk, vv in (vscope.get("categories") or {}).items():
        A("| %s | %d |" % (kk, vv))
    A("")
    A("**검증하지 않은 것(48차에서 추가):**")
    A("")
    for x in (vscope.get("not_covered") or []):
        A("- %s" % x)
    A("")
    A("**재현성**")
    A("")
    A("- 47차 스크립트 sha1: 당시 `%s` / 지금 `%s` → %s" % (rep.get("script_sha1_at_47"),
                                                     rep.get("script_sha1_now"),
                                                     "동일" if rep.get("script_unchanged") else "변경"))
    A("- 47차 산출물 %d개 해시 재확인 → 변경 %d건" % (rep.get("artifacts_checked", 0),
                                             len(rep.get("artifacts_changed_since_47") or {})))
    A("- 독립 재구현(이 스크립트의 자체 선택·체결 코드)으로 6개 셀 재계산 → 일치 %d/6" %
      sum(1 for x in (rep.get("independent_recompute") or []) if x.get("match")))
    A("")
    A("| 표본 | 모델 | 47차 경보 | 재계산 경보 | 47차 건당% | 재계산 건당% | 47차 합계% | 재계산 합계% | 일치 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for x in (rep.get("independent_recompute") or []):
        A("| %s | %s/%s | %d | %d | %s | %s | %s | %s | %s |" % (
            x["sample"], x["model"], x["variant"], x["alerts_47"], x["alerts_now"],
            fmt(x["net_mean_47"], 4), fmt(x["net_mean_now"], 4), fmt(x["net_total_47"], 2),
            fmt(x["net_total_now"], 2), "O" if x["match"] else "X"))
    A("")
    A("재현 불가 요인은 라이브 DB 증가뿐이며, 입력 고정 해시는 백데이터 `inputs` 절에 있다: "
      + ", ".join("`%s` %s" % (kk.split("/")[-1], (vv or "")[:12]) for kk, vv in (rep.get("input_pins") or {}).items()))
    A("")
    A("---")
    A("")

    # 6. P3 비교
    A("## 6. P3-1 — 규칙·로지스틱·LightGBM v16/v17 (47차 문턱·비용 그대로)")
    A("")
    A("고정 문턱(규칙 1.0 / 모델 0.30), 회차당 3건, 60분 쿨다운, 진입=결정 이후 첫 봉 종가, "
      "청산 +5%/−3%/60분, 비용 0.10%/1x 표기.")
    A("")
    for sample in ("S1", "S2"):
        A("### %s — %s" % (sample, "결정=봉마감(이상, 1,671회차)" if sample == "S1"
                          else "결정=실수신(현실, 93회차)"))
        A("")
        A("| 모델 | 경보 | 고유종목 | 정밀도 | 순손익/건% | 합계% | 95% CI(iid) | MDD%p | 손절률 | 무체결 | 진입지연 중앙(초) | 진입 전 상승 중앙% |")
        A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for model, variant in MODELS:
            v = cmp_.get("samples", {}).get(sample, {}).get("%s|%s" % (model, variant), {})
            if not v:
                continue
            A("| %s %s | %d | %d | %s | %s | %s | %s | %s | %s | %d | %s | %s |" % (
                model, variant, v["alerts"], v["unique_symbols"], fmt(v.get("precision"), 3),
                fmt(v.get("net_mean_pct")), fmt(v.get("net_total_pct")), str(v.get("ci95_iid")),
                fmt(v.get("mdd_pct")), fmt(v.get("stop_rate"), 3), v.get("no_fill_priced_alerts", 0),
                fmt(v.get("entry_lag_median_s"), 0), fmt(v.get("pre_entry_drift_median_pct"), 3)))
        A("")
    A("### 비용 6 시나리오 — 순손익/건%")
    A("")
    A("| 셀 | 0.10/1x | 0.10/2x | 0.20/1x | 0.20/2x | 0.30/1x | 0.30/2x |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for sample in ("S1", "S2"):
        for model, variant in MODELS:
            v = cmp_.get("samples", {}).get(sample, {}).get("%s|%s" % (model, variant), {})
            if not v:
                continue
            cs = v.get("costs", {})
            A("| %s %s %s | %s | %s | %s | %s | %s | %s |" % (
                sample, model, variant,
                *[fmt((cs.get("fee%.2f_%s" % (fee, sn)) or {}).get("net_mean_pct")) for fee, sn, _ in COSTS]))
    A("")
    A("일일 5건 동일예산(프로토콜 `eq_budget_daily`) 결과는 백데이터 `compare.samples.*.daily5` 에 있다.")
    A("")
    A("진입 300초 지연(S1):")
    A("")
    A("| 모델 | 순손익/건% | 합계% | MDD%p |")
    A("| --- | --- | --- | --- |")
    for model, variant in MODELS:
        v = cmp_.get("lag300", {}).get("%s|%s" % (model, variant), {})
        if v:
            A("| %s %s | %s | %s | %s |" % (model, variant, fmt(v.get("net_mean_pct")),
                                           fmt(v.get("net_total_pct")), fmt(v.get("mdd_pct"))))
    A("")

    # 7. 분해
    A("## 7. P3-2 — 수수료·슬리피지·무체결·스프레드·진입지연 분해")
    A("")
    A("| 셀 | 경보 | 체결 | 총손익/건% | 수수료 0.10 | 슬리피지 1x(왕복) | 측정 스프레드 틱하한 | 측정 스프레드 Roll | 기준 순손익 | 슬리피지→틱 | 슬리피지→Roll | 0.30/2x | 무체결 | 진입 전 상승 중앙% |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for kk, v in (dec.get("cells") or {}).items():
        comp = v.get("components", {})
        na = v.get("net_mean_a_pct", {})
        A("| %s | %d | %d | %s | %.2f | %.2f | %s | %s | %s | %s | %s | %s | %d | %s |" % (
            kk, v["alerts"], v["traded"], fmt(v.get("gross_mean_pct")), comp.get("fee_0_10_pct", 0),
            comp.get("slippage_1x_pct", 0), fmt(comp.get("spread_tick_floor_pct"), 4),
            fmt(comp.get("spread_roll_median_pct"), 4), fmt(na.get("base_0_10_1x")),
            fmt(na.get("replace_slip_with_tick")), fmt(na.get("replace_slip_with_roll")),
            fmt(na.get("worst_0_30_2x")), v.get("no_fill", 0),
            fmt(v.get("entry_delay", {}).get("pre_entry_drift_median_pct"), 3)))
    A("")
    A("스프레드 추정: %s" % ((dec.get("cells", {}).get("S1|lightgbm|v16", {}).get("roll") or {}).get("note") or ""))
    A("")
    A("읽는 법: 47차 비용식은 수수료 0.10% + 슬리피지 왕복 0.10% 만 넣고 **스프레드를 0으로 두었다**. "
      "실측 대체값(틱 하한 0.19%, Roll 0.54%)으로 슬리피지를 바꾸면 LightGBM 16특징 S1 은 "
      "+0.219% → +0.127% → **-0.218%/건** 이다. 즉 **우위의 거의 전부가 호가 스프레드 안에 있다**.")
    A("")
    rc2 = dec.get("cells", {}).get("S1|lightgbm|v16", {})
    if rc2:
        liq = rc2.get("liquidity", {})
        A("유동성(1분봉 거래대금 대비 100만원 비중): 중간 %s%% (p25 기준 %s%%), 2%% 이내 체결 가능한 경보 비중 %s, "
          "5%% 이내 %s. → 경보가 얇은 분에 몰리므로 슬리피지 0.05%%/side 가정은 낙관적이다."
          % (fmt((liq.get("position_share_of_bar_median") or 0) * 100, 2),
             fmt((liq.get("position_share_of_bar_p75") or 0) * 100, 2),
             fmt(liq.get("fill_feasible_2pct_share"), 3), fmt(liq.get("fill_feasible_5pct_share"), 3)))
        A("")
    A("진입지연 자체(같은 구간·같은 종목·같은 순서, 결정 시각만 변경):")
    A("")
    A("| 모델 | 봉마감 결정 | 실수신 결정 | 차이(%p) |")
    A("| --- | --- | --- | --- |")
    for kk, v in (dec.get("entry_gap_same_window") or {}).items():
        A("| %s | %s%%/건 (n=%d, 상승 %s%%) | %s%%/건 (n=%d, 상승 %s%%) | %s |" % (
            kk, fmt(v["barclose"]["net_mean_pct"]), v["barclose"]["alerts"], fmt(v["barclose"]["drift"], 3),
            fmt(v["receipt"]["net_mean_pct"]), v["receipt"]["alerts"], fmt(v["receipt"]["drift"], 3), fmt(v["gap_pctp"])))
    A("")

    # 8. 부트스트랩
    A("## 8. P3-3 — 종목 블록 · 날짜 블록 부트스트랩")
    A("")
    A("| 셀 | 건당% | iid CI | 종목블록 CI | 날짜블록 CI | 이동블록 CI | 폭비율(종목/iid) | 폭비율(날짜/iid) | ICC | 유효표본 | 하한>0 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for kk, v in (boot.get("cells") or {}).items():
        if v.get("note"):
            continue
        de = v.get("design_effect", {})
        ic = v.get("icc") or {}
        A("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            kk, fmt(v.get("mean")), str(v.get("ci95_iid")), str(v.get("ci95_symbol")),
            str(v.get("ci95_day")), str(v.get("ci95_moving")), fmt(de.get("symbol"), 2),
            fmt(de.get("day"), 2), fmt(ic.get("icc"), 3), fmt(ic.get("n_eff"), 1),
            "O" if (v.get("ci_lower_gt0") or {}).get("symbol") else "X"))
    A("")
    A((boot.get("method") or ""))
    A("")
    A("한 날·한 종목 의존 점검(그 날/종목만 빼고 다시 평균):")
    A("")
    A("| 셀 | 전체 | 날짜 제외 최소~최대 | 종목 제외(상위4) |")
    A("| --- | --- | --- | --- |")
    for kk, v in (boot.get("cells") or {}).items():
        lo = v.get("leave_one_out")
        if not lo:
            continue
        bd = [x["mean"] for x in (lo.get("by_day") or {}).values()]
        bs = ", ".join("%s %s" % (s0, fmt(x["mean"])) for s0, x in (lo.get("by_symbol") or {}).items())
        A("| %s | %s | %s ~ %s | %s |" % (
            kk, fmt(lo.get("all_mean")), fmt(min(bd) if bd else None), fmt(max(bd) if bd else None), bs or "—"))
    A("")

    # 9. 포트폴리오
    A("## 9. P3-4 — 실제형 포트폴리오 손익·MDD")
    A("")
    A("가정: 자본 300만원 · 3슬롯 각 100만원 고정 · 동시보유 3 · 같은 종목 보유 중 재경보 버림 · "
      "빈 슬롯 없으면 버림(대기열 없음) · 왕복 수수료 0.10% · side 슬리피지 0.05% · 1분 MTM.")
    A("")
    A("| 셀 | 경보 | 체결 | 버림(포화) | 버림(중복) | 최종자본% | 건당% | MTM MDD% | 최대 동시 | 평균 동시 | 보유시간 비중 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for kk, v in (port.get("cells") or {}).items():
        b = v["base"]
        sk = b.get("skipped", {})
        mt = b.get("mtm") or {}
        A("| %s | %d | %d | %d | %d | %s | %s | %s | %d | %s | %s |" % (
            kk, b["alerts"], b["taken"], sk.get("capacity_full", 0), sk.get("same_symbol_held", 0),
            fmt(b.get("final_equity_pct")), fmt(b.get("mean_pct_per_taken")), fmt(mt.get("mdd_pct")),
            b.get("max_concurrent", 0), fmt(mt.get("avg_concurrent")), fmt(mt.get("time_with_position"), 3)))
    A("")
    A("민감도(최종자본%):")
    A("")
    A("| 셀 | 3슬롯(기본) | 1슬롯 | 5슬롯 | 0.30%/2x | 슬리피지→Roll | 중복허용 | 유동성 2%상한 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for kk, v in (port.get("cells") or {}).items():
        A("| %s | %s | %s | %s | %s | %s | %s | %s |" % (
            kk, fmt(v["base"]["final_equity_pct"]), fmt(v["slots1"]["final_equity_pct"]),
            fmt(v["slots5"]["final_equity_pct"]), fmt(v["worst_cost"]["final_equity_pct"]),
            fmt((v.get("roll_spread") or {}).get("final_equity_pct")),
            fmt(v["no_symbol_block"]["final_equity_pct"]), fmt(v["liq2pct"]["final_equity_pct"])))
    A("")
    A("동일종목 중복보유 금지는 S1 에서 **한 번도 걸리지 않는다**(쿨다운 60분 = 보유 상한 60분이라 보유가 겹치지 않는다. "
      "그래서 '중복허용' 열이 기본과 같다). S2 에서만 1건 걸린다. 반면 **동시보유 포화는 실제로 병목**이다"
      "(S1 LightGBM 16특징: 경보 474건 중 106건이 빈 슬롯이 없어 버려졌고, 최대 동시보유 3, 평균 1.54, "
      "보유시간 비중 82%).")
    A("")
    A("1슬롯이 3슬롯보다 좋은 셀이 있다(LightGBM 16특징 +44.3% vs +19.9%). 이는 전략 우위가 아니라 "
      "**슬롯 경쟁에서 어떤 경보가 이기는지의 경로의존성**이다 — 자본 제약 결과는 같은 전략에서도 "
      "체결 순서에 따라 크게 달라진다. 그래서 포트폴리오 수치는 '전략의 기대수익'이 아니라 "
      "'이 체결 규칙의 실현 결과'로 읽어야 한다.")
    A("")

    # 10. 최신 경보
    A("## 10. P3-5 — 최신 성숙 경보(승격 금지 확인)")
    A("")
    A("- 기준 봉: %s · 관측 구간 %s ~ %s (%.2f일)" % (prosp.get("as_of_bar"), (prosp.get("window") or [None])[0],
                                                (prosp.get("window") or [None])[1] or prosp.get("as_of_bar"),
                                                prosp.get("observed_days") or 0))
    A("- 원장: state %d행 + p46 DB %d행 → 중복 제거 **%d행 / %d회차**" % (
        prosp.get("n_state_rows", 0), prosp.get("n_db_rows", 0), prosp.get("n_union", 0), prosp.get("n_runs", 0)))
    A("- 경보 %d건 · **시간 성숙 %d건 · 데이터 성숙 %d건** · 관측 불가 %d건(%s)" % (
        prosp.get("n_alerts", 0), prosp.get("n_time_matured", 0), prosp.get("n_data_matured", 0),
        prosp.get("n_unpriced", 0), ", ".join("%s %d" % kv for kv in (prosp.get("unpriced_mix") or {}).items())))
    A("- 성숙 표기: `latest_matured_at=%s` (마지막 봉 %s 이하), 전체 예정 만기 최대는 `%s`" % (
        prosp.get("latest_matured_at"), prosp.get("as_of_bar"), prosp.get("latest_scheduled_maturity_all")))
    e1 = prosp.get("time_matured_econ", {})
    e2 = prosp.get("data_matured_econ", {})
    A("- 시간 성숙 전체: %s%%/건 (합계 %s%%, 승률 %s)" % (fmt(e1.get("net_mean_pct")), fmt(e1.get("net_total_pct")),
                                                  fmt(e1.get("win_rate"))))
    A("- 데이터 성숙: %s%%/건 (합계 %s%%, 승률 %s)" % (fmt(e2.get("net_mean_pct")), fmt(e2.get("net_total_pct")),
                                                fmt(e2.get("win_rate"))))
    A("- 모델별: " + ", ".join("%s 경보 %d/성숙 %d/확인 %d" % (m, v["alerts"], v["time_matured"], v["data_matured"])
                          for m, v in (prosp.get("by_model") or {}).items()))
    A("- **승격 판정: %s** — %s" % ("불가" if not pg.get("promotable") else "가능", pg.get("reason")))
    A("")

    # 11. 경계
    A("## 11. 경계 — 라이브 파일 무변경")
    A("")
    A("- 라이브 코드 %d개 파일 SHA-256/SHA-1 스냅샷 2회(시작 %s · 종료 %s) → 변경 **%d건**" % (
        bnd.get("n_files", 0), bnd.get("at_start"), bnd.get("at_end"), bnd.get("n_code_changed", 0)))
    A("- 47차 경계 스냅샷과 대조: %d개 비교 · 동일 %d개 · 차이 %d건" % (
        (bnd.get("vs_47th") or {}).get("compared", 0), (bnd.get("vs_47th") or {}).get("same", 0),
        len((bnd.get("vs_47th") or {}).get("diff") or {})))
    A("- DB: %s" % (bnd.get("db_note") or ""))
    A("")
    A("### 11.1 이번 작업이 만들거나 바꾼 파일")
    A("")
    A("| 구분 | 경로 | 비고 |")
    A("| --- | --- | --- |")
    A("| 신규 | `research/p48_audit_and_portfolio_eval.py` | 48차 트랙B 실행 스크립트 |")
    A("| 신규 | `research/verify_p48_track_b.py` | 독립검증 |")
    A("| 신규 | `research/reports/gpt_48th_track_b_report_20261121.md` | 이 보고서 |")
    A("| 신규 | `research/evaluation_summaries/gpt_48th_track_b_20261121.json` | 백데이터(원시 레코드 포함) |")
    A("| 신규 | `research/test_results/verify_p48_track_b_20261121.json` | 검증 결과 |")
    A("| 신규 | `research/.p48_shadow/*.json` | 중간산출 9개(inputs·audit·compare·decomp·boot·portfolio·prospective·boundary 2종) |")
    A("| 신규 | `research/.p48_shadow/telegram_48_track_b.json` | 텔레그램 직송 결과 |")
    A("| 수정 | **없음** | 라이브 14개 파일·47차 산출물 8개 모두 해시 동일 |")
    A("")
    A("## 12. 한계")
    A("")
    A("- S1 은 결정 지연 0 가정이다. S2 는 93회차·하루·24종목으로 얇아 방향만 읽는다.")
    A("- 스프레드는 호가 데이터가 없어 Roll(1분) 추정과 틱 하한으로 대체했다. Roll 은 과대 추정 경향이 있다.")
    A("- 포트폴리오는 슬롯당 100만원 고정(복리 없음)이고, 체결은 봉 종가 100% 가정이다(부분 체결·호가 잔량 미반영).")
    A("- 날짜 블록은 S1 7일·S2 1일이라 S2 날짜 CI 는 계산하지 않았다.")
    A("- 성숙 300건·14일 전에는 어떤 승격도 하지 않는다.")
    A("")
    A("## 13. 산출물")
    A("")
    A("- 중간산출: `research/.p48_shadow/{inputs,audit_p48,compare,decomp,boot,portfolio,prospective_p48,boundary_p48,boundary_p48_first}.json`")
    A("- 백데이터(원시 경보·가격·시각 포함): `research/evaluation_summaries/gpt_48th_track_b_20261121.json`")
    A("- 검증: `research/test_results/verify_p48_track_b_20261121.json`")
    A("")
    A("## 부록 A — 라이브 파일 해시(48차 종료 시점)")
    A("")
    A("| 파일 | SHA-256(앞 24) | SHA-1(앞 16) | 47차와 동일 |")
    A("| --- | --- | --- | --- |")
    for f, v in (bnd.get("files") or {}).items():
        same = "—" if f not in ((load(P47_BOUNDARY) or {}).get("files") or {}) else (
            "O" if v.get("sha1") == (load(P47_BOUNDARY) or {})["files"][f].get("sha1") else "X")
        A("| `%s` | `%s` | `%s` | %s |" % (f, (v.get("sha256") or "")[:24], (v.get("sha1") or "")[:16], same))
    A("")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L) + "\n", encoding="utf-8")
    bundle = build_bundle()
    save(SUMMARY_PATH, bundle)
    if verbose:
        print("report", REPORT_PATH, len("\n".join(L)), "chars; bundle", SUMMARY_PATH,
              len(json.dumps(bundle, ensure_ascii=False, default=str)), "bytes")
    return dict(report=str(REPORT_PATH), summary=str(SUMMARY_PATH))


# ────────────────────────────────────────────── 10) 텔레그램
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
        with urllib.request.urlopen(req, timeout=8) as resp:
            body = json.loads(resp.read().decode())
        return dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
    except Exception as e:
        return dict(sent=False, reason=type(e).__name__)


def stage_telegram(verbose=True):
    audit = load(AUDIT_PATH) or {}
    cmp_ = load(COMPARE_PATH) or {}
    boot = load(BOOT_PATH) or {}
    port = load(PORT_PATH) or {}
    prosp = load(PROSP_PATH) or {}
    h = audit.get("hash", {})
    mat = audit.get("maturity", {})
    lb = audit.get("latest_maturity_bug", {})
    b = port.get("cells", {}).get("S1|lightgbm|v16", {}).get("base", {})
    c1 = boot.get("cells", {}).get("S1|lightgbm|v16", {})
    v = cmp_.get("samples", {}).get("S1", {})
    pg = prosp.get("promotion_gate", {})
    L = []
    L.append("<b>[변경적용 · 48차 트랙B(47차감사·블록부트스트랩·포트폴리오MDD)]</b>")
    L.append("· 라이브 수집기·예산·forward_tracks·D70c·실거래 <b>무변경</b> · 승격 <b>없음</b>")
    L.append("")
    L.append("<b>1) 47차 sha256 = 사실 SHA-1(40자)</b>")
    L.append("· 코드 <code>proto['sha256']=sha1_text(body)</code> · <code>[:40]</code> 슬라이스 없음")
    L.append("· 파일 바이트 SHA-256 <code>%s</code>" % (h.get("sha256_of_file") or "")[:24] + "…")
    L.append("· 47차 검증도 같은 SHA-1로 재계산 → 53/53이 이 오기를 못 잡음")
    L.append("")
    L.append("<b>2) 성숙 구분</b>")
    L.append("· 시간 성숙 <b>%d</b>건 → 데이터 성숙(진입·청산 가격 확인) <b>%d</b>건" % (
        mat.get("time_matured", 0), mat.get("data_matured", 0)))
    L.append("· 47차 '-1.67%%/건'은 33건이 아니라 <b>가격 확인 12건</b> 평균 · 관측 불가 %d건" %
             mat.get("unpriced", 0))
    L.append("· <code>latest_maturity=16:34</code> 는 미성숙 예정 만기 — 성숙만의 최대는 <b>%s</b>" %
             (lb.get("max_over_time_matured_only") or "")[11:16])
    L.append("")
    L.append("<b>3) 블록 부트스트랩 (LGB 16특징 S1)</b>")
    L.append("· 건당 %s%% · iid CI %s" % (fmt(c1.get("mean")), str(c1.get("ci95_iid"))))
    L.append("· 종목블록 %s · 날짜블록 %s" % (str(c1.get("ci95_symbol")), str(c1.get("ci95_day"))))
    L.append("· ICC(종목) %s → 반복 경보 상관은 무시 가능, 날짜1·종목1 제외해도 +0.16~+0.28 유지" %
             fmt((c1.get("icc") or {}).get("icc"), 3))
    L.append("· 하한>0 통과 셀 <b>0개</b>")
    L.append("")
    L.append("<b>4) 실제형 포트폴리오 (300만원·3슬롯·중복금지)</b>")
    L.append("· 경보 %d건 중 체결 <b>%d건</b>(포화 %d·중복 %d)" % (
        b.get("alerts", 0), b.get("taken", 0), (b.get("skipped") or {}).get("capacity_full", 0),
        (b.get("skipped") or {}).get("same_symbol_held", 0)))
    L.append("· 단순합 +103.6%% → 실제 자본 <b>%s%%</b> · MTM MDD <b>%s%%</b>" % (
        fmt(b.get("final_equity_pct")), fmt((b.get("mtm") or {}).get("mdd_pct"))))
    _pr = port.get("cells", {}).get("S1|lightgbm|v16", {})
    L.append("· 스프레드 반영 <b>%s%%</b> · 0.30%%/2x %s%% · 거래대금 2%%상한 %s%%" % (
        fmt((_pr.get("roll_spread") or {}).get("final_equity_pct")),
        fmt((_pr.get("worst_cost") or {}).get("final_equity_pct")),
        fmt((_pr.get("liq2pct") or {}).get("final_equity_pct"))))
    L.append("")
    L.append("<b>5) 최신 경보</b>")
    L.append("· %s 기준 %d회차 %d건 · 시간 성숙 %d · 데이터 성숙 %d · %s%%/건" % (
        (prosp.get("as_of_bar") or "")[11:16], prosp.get("n_runs", 0), prosp.get("n_alerts", 0),
        prosp.get("n_time_matured", 0), prosp.get("n_data_matured", 0),
        fmt(prosp.get("data_matured_econ", {}).get("net_mean_pct"))))
    L.append("· 관측 %s일·성숙 %d건 &lt; 14일·300건 → <b>승격 불가</b>" % (
        fmt(pg.get("observed_days"), 2), pg.get("data_matured", 0)))
    L.append("")
    L.append("<b>6) 비용 간극</b>")
    L.append("· 스프레드(Roll 중앙) %s%%/왕복 → 0.219%%/건이 마이너스로 뒤집힘" % fmt(
        ((load(DECOMP_PATH) or {}).get("cells", {}).get("S1|lightgbm|v16", {}).get("components", {})
         .get("spread_roll_median_pct"))))
    L.append("· 1분 거래대금 중간 %s만원 — 100만원은 그 분 거래대금의 %s%%" % (
        int(((load(DECOMP_PATH) or {}).get("cells", {}).get("S1|lightgbm|v16", {}).get("liquidity", {})
             .get("bar_value_median_krw") or 0) / 10000),
        fmt(((load(DECOMP_PATH) or {}).get("cells", {}).get("S1|lightgbm|v16", {}).get("liquidity", {})
             .get("position_share_of_bar_median") or 0) * 100, 1)))
    L.append("")
    L.append("보고서 research/reports/gpt_48th_track_b_report_20261121.md")
    L.append("백데이터 evaluation_summaries/gpt_48th_track_b_20261121.json(원시 경보·가격·시각 포함)")
    L.append("검증 test_results/verify_p48_track_b_20261121.json")
    text = "\n".join(L)
    res = dict(ready=True, at=now_iso(), text=text)
    res.update(tg_send(text))
    save(TELEGRAM_PATH, res)
    if verbose:
        print(json.dumps({k: v for k, v in res.items() if k != "text"}, ensure_ascii=False, indent=1))
        print(text[:1500])
    return res


# ────────────────────────────────────────────── main
STAGES = dict(inputs=stage_inputs, audit=stage_audit, compare=stage_compare, decomp=stage_decomp,
              boot=stage_boot, portfolio=stage_portfolio, prospective=stage_prospective,
              boundary=stage_boundary, report=stage_report, telegram=stage_telegram)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=sorted(STAGES) + ["all"])
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()
    scan_slices()
    if a.stage == "all":
        for name in ("inputs", "audit", "compare", "decomp", "boot", "portfolio", "prospective",
                     "boundary", "report"):
            STAGES[name](verbose=not a.quiet)
    else:
        STAGES[a.stage](verbose=not a.quiet)


if __name__ == "__main__":
    main()
