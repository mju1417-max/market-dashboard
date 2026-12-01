#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P78 P1-E — 독립 오라클 검증(동어반복 제거). 합성 + 실데이터.

  O1 미래봉 조작 불변성: 신호 시점 이후 봉을 바꿔도 그 시점 특징·시장중앙값이 변하지 않아야 한다.
     (같은 시험에서 구버전 'leaky' 방식은 값이 변해야 한다 = 검출력 증명)
  O2 봉 공백: 2분 간격 봉에서 'i+60봉'이 아니라 60분 경계에서 끊기는지(관측봉 30개).
  O3 장 초반 신호: KR 09:05 / US 09:35 / UP 00:05 에 직전 세션 히스토리로 특징·적격이 살아있는지.
  O4 조기폐장·세션종료: 60/120분 창이 세션을 넘으면 CENSORED, 강제청산 사유 SESSION_END.
  O5 고정 임계값·비용·자본잔고 산술: 학습구간 q80 임계값 고정, 비용 차감, 자본 복리·MDD를 독립 재계산과 대조.
  O6 동일봉 TP/SL 동시: AMBIGUOUS_ORDER 분리 + 보수(SL) 결과와 TP우선 대안 병기.
산출: <WORKSPACE>/research/test_results/verify_p78_20261123.json
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p78_common as C
from p78_strategy import portfolio

KST = C.KST
RES = []


def rec(tid, name, ok, detail):
    RES.append(dict(id=tid, name=name, pass_=bool(ok), detail=detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {tid} {name}")
    if not ok:
        print("   ", json.dumps(detail, ensure_ascii=False)[:800])


def synth(seed=7, n=700, syms=40, start=None, step=60):
    rng = np.random.default_rng(seed)
    start = start or int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp())
    st = {}
    for k in range(syms):
        ts = start + np.arange(n) * step
        c = 100 * np.exp(np.cumsum(rng.normal(0, 0.001, n)))
        o = np.r_[c[0], c[:-1]]
        h = np.maximum(o, c) * (1 + np.abs(rng.normal(0, 0.0005, n)))
        l = np.minimum(o, c) * (1 - np.abs(rng.normal(0, 0.0005, n)))
        v = np.abs(rng.normal(1000, 200, n))
        st[f"S{k}"] = dict(ts=ts.astype(np.int64), o=o, h=h, l=l, c=c, v=v,
                           days=C.day_index(ts, "UP"), mins=C.minute_of_day(ts, "UP"))
    return st


# ─────────────────────────────────────────────── O1
def o1_future_invariance():
    st = synth()
    sym = "S0"
    i = 400
    idx = C.market_index(st)
    look = C.MktLookup(idx)
    f0 = C.features(st[sym])
    m30_0, m60_0 = look.at(st[sym]["ts"][[i]])
    keys = ["ret_5", "ret_30", "ret_60", "rng_60", "pos240", "volx_5", "tv_z2", "slope_60"]
    base = {k: float(f0[k][i]) for k in keys}
    base["mkt30"] = float(m30_0[0]); base["mkt60"] = float(m60_0[0])

    # 미래봉만 조작(시점 이후 3배, 고가 2배)
    st2 = {}
    for s, d in st.items():
        d2 = {kk: (vv.copy() if isinstance(vv, np.ndarray) else vv) for kk, vv in d.items()}
        m = d2["ts"] > d["ts"][i]
        for kk in ("o", "h", "l", "c"):
            d2[kk][m] *= 3.0
        d2["v"][m] *= 10.0
        st2[s] = d2
    f1 = C.features(st2[sym])
    idx2 = C.market_index(st2)
    look2 = C.MktLookup(idx2)
    m30_1, m60_1 = look2.at(st[sym]["ts"][[i]])
    after = {k: float(f1[k][i]) for k in keys}
    after["mkt30"] = float(m30_1[0]); after["mkt60"] = float(m60_1[0])
    diff = {k: (None if (not np.isfinite(base[k]) and not np.isfinite(after[k]))
               else abs((after[k] or 0) - (base[k] or 0))) for k in base}
    same = all(v is not None and v < 1e-9 for v in diff.values())
    # 검출력: leaky 방식은 변해야 한다
    il = C.market_index(st, leaky=True); il2 = C.market_index(st2, leaky=True)
    lk = (st[sym]["ts"][i] // 1800 * 1800)
    j = int(min(np.searchsorted(il["bucket_ts"], lk), len(il["bucket_ts"]) - 1))
    j2 = int(min(np.searchsorted(il2["bucket_ts"], lk), len(il2["bucket_ts"]) - 1))
    leak_change = abs(float(il["med30"][j]) - float(il2["med30"][j2])) > 1e-9
    rec("O1", "미래봉 조작 시 신호시점 특징·시장중앙 불변 (leaky는 변해야 검출력 있음)",
        same and leak_change,
        dict(diff=diff, leaky_med30_before=round(float(il["med30"][j]), 6),
             leaky_med30_after=round(float(il2["med30"][j2]), 6), leaky_changed=leak_change))


# ─────────────────────────────────────────────── O2
def o2_gap():
    rng = np.random.default_rng(11)
    n = 301
    start = int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp())
    ts = start + np.arange(n) * 120            # 2분 간격
    c = 100 + rng.normal(0, 0.05, n)
    o = np.r_[c[0], c[:-1]]
    h = np.maximum(o, c) + 0.05
    l = np.minimum(o, c) - 0.05
    i = 10
    ets = int(ts[i + 1]); epx = float(o[i + 1])
    k, target_end, obs_end, status = C._win_bounds(ts, ets, 60, None, None)
    n_bars = k - (i + 1) + 1
    span_min = (ts[k] + 60 - ets) / 60.0
    idx_based_min = (ts[i + 60] + 60 - ets) / 60.0     # 구버전 i+60봉이 뜻하는 실제 시간
    lab = C.labels(ts, h, l, c, i, ets, epx, None, int(ts[-1] + 60))
    ok = (n_bars == 30) and (58.0 <= span_min <= 60.0) and lab[60]["obs_bars"] == 30 and idx_based_min >= 119.0
    rec("O2", "2분 간격 봉에서 60분 창은 30봉·60분 이내에서 끊김(i+60봉=120분과 구분)",
        ok, dict(obs_bars=n_bars, span_min=span_min, old_index_based_minutes=idx_based_min,
                 label_status=lab[60]["status"], label_obs=lab[60]["obs_bars"]))


# ─────────────────────────────────────────────────────────────── O3
def _session_synth(market, mode, day, first_min, last_min, prior_days=2):
    """직전 세션(들) 히스토리 + 당일 세션 봉을 가진 합성 종목."""
    off = C.MARKETS[market]["offset"]
    rng = np.random.default_rng(23)
    ts_all = []
    base_day = datetime(2026, 11, 18, tzinfo=timezone.utc)
    for dd in range(prior_days + 1):
        d0 = base_day + timedelta(days=dd)
        d0u = int(d0.timestamp())
        mins = range(first_min, last_min)
        ts_all.extend([(d0u - off) + m * 60 for m in mins])
    ts = np.array(ts_all, np.int64)
    keep = ts <= int(day.timestamp()) + last_min * 60 - off
    ts = np.unique(ts[keep])
    n = ts.size
    c = 100 * np.exp(np.cumsum(rng.normal(0, 0.0015, n)))
    o = np.r_[c[0], c[:-1]]
    h = np.maximum(o, c) * 1.0008
    l = np.minimum(o, c) * 0.9992
    d = dict(ts=ts, o=o, h=h, l=l, c=c, v=np.full(n, 5.0e8),
             days=C.day_index(ts, market), mins=C.minute_of_day(ts, market))
    return d


def o3_early_session():
    out = {}
    cases = [("KR", "full", (540, 930), 545),      # 09:05
             ("US", "regular", (570, 960), 575),   # 09:35
             ("UP", "full", (0, 1440), 5)]          # 00:05
    okall = True
    for market, mode, (a, b), target in cases:
        day = datetime(2026, 11, 20, tzinfo=timezone.utc)
        d = _session_synth(market, mode, day, a, b, prior_days=2)
        m = (d["mins"] >= a) & (d["mins"] < b)
        dd = {k: (v[m] if isinstance(v, np.ndarray) else v) for k, v in d.items()}
        f = C.features(dd)
        # 목표 시각 인덱스 — **마지막 거래일**의 해당 분(직전 세션 히스토리를 쓴 상태)
        cand = np.flatnonzero(dd["mins"] == target)
        k = int(cand[-1])
        ar = np.arange(dd["ts"].size)
        hist_ok = k >= C.MIN_HIST
        ret5 = f["ret_5"][k]
        ret30 = f["ret_30"][k]
        # 장 시작 5분 뒤의 30분 수익률은 '세션 밖(직전 세션)' 기준봉을 요구하므로 시간정확·신선도
        # 가드에 의해 NaN이 정상이다. 적격성은 이력·거래대금(직전 세션 봉 포함 bar-count 창)으로 판정한다.
        k2 = int(np.flatnonzero(dd["mins"] == min(target + 35, b - 1))[-1]) if market != "UP" else k
        ret30_mid = f["ret_30"][k2]
        ok = bool(hist_ok and np.isfinite(ret5) and f["bars_hist"][k] >= C.MIN_HIST
                  and np.isfinite(f["turnover_60"][k]) and f["turnover_60"][k] > 0
                  and np.isfinite(ret30_mid))
        out[market] = dict(target_minute=target, idx=k, bars=k + 1, hist_ok=bool(hist_ok),
                           ret_5=None if not np.isfinite(ret5) else round(float(ret5), 5),
                           ret_30_at_open=None if not np.isfinite(ret30) else round(float(ret30), 5),
                           ret_30_35min_later=None if not np.isfinite(ret30_mid) else round(float(ret30_mid), 5),
                           turnover=None if not np.isfinite(f["turnover_60"][k]) else float(f["turnover_60"][k]),
                           day_min=float(dd["mins"][k]))
        okall = okall and ok
    rec("O3", "장 초반(KR 09:05·US 09:35·UP 00:05) 직전 세션 히스토리로 이력·거래대금·5분 수익률 살아있음", okall, out)


# ─────────────────────────────────────────────────────────────── O4
def o4_early_close():
    # 조기폐장일(09:00~12:00) + 다음 정상일(09:00~15:30). 데이터는 다음날까지 이어지므로
    # 데이터 종료(NOT_MATURED)가 아니라 **세션 종료(CENSORED)** 경로가 발동해야 한다.
    off = C.MARKETS["KR"]["offset"]
    rng = np.random.default_rng(31)
    d0 = int(datetime(2026, 11, 19, tzinfo=timezone.utc).timestamp())
    ts1 = [(d0 - off) + m * 60 for m in range(540, 720)]            # 조기폐장 12:00
    ts2 = [(d0 + 86400 - off) + m * 60 for m in range(540, 930)]    # 다음 정상일 15:30
    ts = np.array(ts1 + ts2, np.int64)
    n = ts.size
    c = 100 + rng.normal(0, 0.05, n)
    o = np.r_[c[0], c[:-1]]
    h = np.maximum(o, c) + 0.03
    l = np.minimum(o, c) - 0.03
    d = dict(ts=ts, o=o, h=h, l=l, c=c, v=np.full(n, 1e8),
             days=C.day_index(ts, "KR"), mins=C.minute_of_day(ts, "KR"))
    store = {"X": d}
    sends = C.session_ends(store, "KR", "full")
    day1 = int(d["days"][0])
    m = (d["mins"] == 690) & (d["days"] == day1)      # 11:30, 조기폐장일
    i = int(np.flatnonzero(m)[0])
    ets = int(d["ts"][i + 1]); epx = float(d["o"][i + 1])
    data_end = int(d["ts"][-1] + 60)
    lab = C.labels(d["ts"], d["h"], d["l"], d["c"], i, ets, epx, sends.get(day1), data_end)
    ex = C.exits(d["ts"], d["h"], d["l"], d["c"], i, ets, epx, sends.get(day1), data_end, 0.5)
    ok = (lab[60]["status"] == "CENSORED" and lab[120]["status"] == "CENSORED"
          and ex[C.PRIMARY_RULE]["reason"] == "SESSION_END"
          and ex[C.PRIMARY_RULE]["exit_ts"] <= sends.get(day1))
    rec("O4", "조기폐장(12:00) 창은 CENSORED, 청산은 세션종료 가격·시각으로 강제(미래 관측 없음)",
        ok, dict(session_end_kst=datetime.fromtimestamp(sends.get(day1), KST).strftime("%m-%d %H:%M"),
                 h60=lab[60]["status"], h120=lab[120]["status"],
                 exit_reason=ex[C.PRIMARY_RULE]["reason"],
                 exit_hold_min=ex[C.PRIMARY_RULE]["hold_min"],
                 exit_ts_kst=datetime.fromtimestamp(int(ex[C.PRIMARY_RULE]["exit_ts"]), KST).strftime("%m-%d %H:%M")))


# ─────────────────────────────────────────────────────────────── O5
def o5_threshold_and_capital():
    rng = np.random.default_rng(5)
    # 학습구간 점수 1000개 → q80 고정
    tr_scores = rng.uniform(0, 1, 1000)
    thr = float(np.quantile(tr_scores, 0.80))
    oos_scores = rng.uniform(0, 1, 400)
    sel = oos_scores >= thr
    thr_ok = abs(sel.mean() - 0.20) < 0.06
    # 자본잔고 복리·MDD 독립 계산
    nets = [1.0, -1.5, 2.0, -1.5, 0.5, -1.5, 2.0]
    # 슬롯 제약이 개입하지 않도록 거래를 시간순으로 분리(진입 1000s 간격, 보유 600s)
    trades = [dict(symbol=f"S{k}", entry_ts=1000 * k, exit_ts=1000 * k + 600, hold=10, score=0.9,
                   is_train=False, pattern="X", _ambig=False, _net_alt=None,
                   **{C.PRIMARY_RULE: nets[k]}) for k in range(len(nets))]
    res = portfolio(trades, C.PRIMARY_RULE, off=0)
    eq = 100.0; peak = 100.0; mdd = 0.0
    for n in nets:
        eq += (eq / 3) * n / 100.0
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak * 100.0)
    ok = (abs(res["portfolio_return_pct"] - (eq - 100)) < 2e-3
          and abs(res["realized_mdd_pct"] - mdd) < 2e-3
          and abs(res["mean_net"] - float(np.mean(nets))) < 2e-3
          and abs(res["net_per_sent_pct"] - float(np.sum(nets)) / len(nets)) < 2e-3
          and abs(res["pnl_per_sent_capital"] - (eq - 100) / len(nets)) < 2e-3
          and thr_ok)
    rec("O5", "학습구간 고정 임계값(q80)·비용 차감·자본 복리·실현MDD·발송1건당 순손익 산술 일치",
        ok, dict(thr=round(thr, 4), oos_share_above_thr=round(float(sel.mean()), 4),
                 portfolio_return_impl=round((eq - 100), 6), portfolio_return_calc=res["portfolio_return_pct"],
                 mdd_impl=round(mdd, 6), mdd_calc=res["realized_mdd_pct"],
                 mean_net_impl=round(float(np.mean(nets)), 6), mean_net_calc=res["mean_net"],
                 net_per_sent_pct_calc=res["net_per_sent_pct"],
                 pnl_per_sent_capital_calc=res["pnl_per_sent_capital"],
                 units=dict(net_per_sent_pct="거래수익률 %p/발송",
                            pnl_per_sent_capital="자본손익(초기자본 100)/발송")))


# ─────────────────────────────────────────────────────────────── O6
def o6_ambiguous():
    ts = np.array([0, 60, 120, 180, 240, 300], np.int64)
    o = np.array([100., 100, 100, 100, 100, 100])
    h = np.array([100., 102.5, 100, 100, 100, 100])
    l = np.array([100., 97.8, 100, 100, 100, 100])
    c = np.array([100., 101, 100, 100, 100, 100])
    ex = C.exits(ts, h, l, c, 0, 60, 100.0, None, 400, 1.0)[C.PRIMARY_RULE]
    ok = (ex["reason"] == "AMBIGUOUS_ORDER" and ex["net"] == -1.5 and ex["net_alt"] == 2.0)
    rec("O6", "동일 1분봉 TP·SL 동시 터치 → AMBIGUOUS_ORDER 분리 + 보수(SL)·TP우선 결과 병기",
        ok, dict(reason=ex["reason"], conservative_net=ex["net"], tp_first_net=ex["net_alt"]))


# ─────────────────────────────────────────────────────────────── O7 (실데이터)
def o7_real_future_invariance():
    """실데이터: 특정 종목·시점 이후 봉을 메모리에서 조작해도 그 시점 특징이 불변인지."""
    import sqlite3
    conn = C.ro(C.MARKETS["KR"]["db"])
    sym = conn.execute("SELECT symbol FROM candles_1m GROUP BY symbol ORDER BY COUNT(*) DESC LIMIT 1").fetchone()[0]
    ld = C.load_symbol_sqlite(conn, "symbol", sym, "int", C.CUTOFF_TS)
    conn.close()
    ts, o, h, l, c, v = ld
    m = (C.minute_of_day(ts, "KR") >= 540) & (C.minute_of_day(ts, "KR") < 930)
    d = dict(ts=ts[m], o=o[m], h=h[m], l=l[m], c=c[m], v=v[m],
             days=C.day_index(ts[m], "KR"), mins=C.minute_of_day(ts[m], "KR"))
    i = int(len(d["c"]) * 0.6)
    f0 = C.features(d)
    d2 = {k: (vv.copy() if isinstance(vv, np.ndarray) else vv) for k, vv in d.items()}
    mm = d2["ts"] > d["ts"][i]
    for k in ("o", "h", "l", "c"):
        d2[k][mm] *= 5.0
    f1 = C.features(d2)
    keys = ["ret_30", "ret_60", "rng_120", "pos240", "volx_15", "tv_z2", "slope_60", "ipos"]
    diffs = {k: (None if (not np.isfinite(f0[k][i]) and not np.isfinite(f1[k][i]))
                 else float(abs(np.nan_to_num(f0[k][i]) - np.nan_to_num(f1[k][i])))) for k in keys}
    ok = all(v is not None and v < 1e-9 for v in diffs.values())
    rec("O7", "실데이터(최다봉 KR 종목) 미래봉 5배 조작에도 신호시점 특징 불변", ok,
        dict(symbol=sym, idx=i, diffs=diffs))


def main():
    o1_future_invariance()
    o2_gap()
    o3_early_session()
    o4_early_close()
    o5_threshold_and_capital()
    o6_ambiguous()
    o7_real_future_invariance()
    npass = sum(1 for r in RES if r["pass_"])
    out = dict(generated_kst=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               note="P78 독립 오라클. 동어반복(같은 식 재계산) 대신 합성 오라클·실데이터 조작으로 검증.",
               total=len(RES), passed=npass, failed=len(RES) - npass, tests=RES)
    p = "<WORKSPACE>/research/test_results/verify_p78_20261123.json"
    os.makedirs(os.path.dirname(p), exist_ok=True)
    json.dump(out, open(p, "w"), ensure_ascii=False, indent=1)
    print(f"\n{npass}/{len(RES)} PASS → {p}")
    return 0 if npass == len(RES) else 1


if __name__ == "__main__":
    sys.exit(main())
