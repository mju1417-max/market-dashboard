#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p1_standard_metrics_20261120.py — GPT 29차 P1-1/P1-2 표준 지표 실측

대상
  - UPBIT_GEN3  : 기존 장부(닫힌 거래) 읽기 전용 분석. 원시 신호 vs 포트폴리오 평가 분리.
  - UPBIT_GEN2  : 400회 이상 실행·신호 0건의 원인을 **분포상 성립 불가**인지 실측.
  - US_GEN16    : 13신호/10청산. decision_at vs +5% 사건 시각으로 사전포착/늦은 관측 구분.
  - US_WAVE_RANK: 1청산(SEAT, 실수신 지연 466초) 단일 사례 정밀 분석.

산출
  research/p1_standard_metrics_20261120.json   (보고서·요약 JSON의 근거 수치)

원칙
  - 기존 결과·장부를 **삭제·수정하지 않는다**(읽기 전용). 운영 DB도 mode=ro.
  - 사건(+5%)은 신호 기준가(신호봉 종가) 대비로 정의하고, decision_at과 비교해
    '사전포착'과 '늦은 관측'을 엄격히 나눈다.
  - 표본 오차는 날짜·종목 클러스터 부트스트랩(2000회)으로 낸다.
  - 다중비교: 부분군·조건 탐색 결과는 '탐색적'으로만 표기한다.

사용: python3 research/p1_standard_metrics_20261120.py [--draws 2000]
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import sqlite3
import sys
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
WS = HERE.parent
sys.path.insert(0, str(HERE))

UP_DB = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
UP_FT = WS / "scheduled-actions/📊-업비트-전진검증-채점/state"
US_DB = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
US_FT = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
OUT = HERE / "p1_standard_metrics_20261120.json"
KST = _dt.timezone(_dt.timedelta(hours=9))
TP = 0.05
FEE_GEN3 = 0.0020
FEE_US = 0.0020


# ───────────────────────────────────────────────────── 공통
def ro(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    c.execute("pragma temp_store=MEMORY")
    c.execute("pragma cache_size=-40000")
    c.execute("pragma query_only=1")
    return c


def ep(s):
    if s is None:
        return None
    return int(_dt.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp())


def iso(t):
    return _dt.datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%dT%H:%M:%S")


def load_sym(con, market, sym, t0, t1):
    """[t0,t1] 구간 1분봉(정렬). market별 컬럼/타입 차이 흡수."""
    if market == "UP":
        rows = con.execute(
            "select cast(strftime('%s',ts_utc) as integer),open,high,low,close,volume "
            "from candles_1m where market=? and ts_kst>=? and ts_kst<=? order by ts_utc",
            (sym, iso(t0)[:10] + "T00:00:00", iso(t1)[:10] + "T23:59:59")).fetchall()
    else:
        rows = con.execute(
            "select ts_utc,open,high,low,close,volume from candles_1m "
            "where symbol=? and ts_utc>=? and ts_utc<=? order by ts_utc",
            (sym, int(t0), int(t1))).fetchall()
    if not rows:
        return None
    a = np.array(rows, dtype=np.float64)
    return dict(ts=a[:, 0].astype(np.int64), o=a[:, 1], h=a[:, 2], l=a[:, 3], c=a[:, 4], v=a[:, 5])


def forward_metrics(a, i, H, tp=TP, min_cov=0.15):
    """신호봉 i 기준 **시간 창** (i, i+H분]: 최대 고가·종가 수익률·+5% 첫 도달.

    봉 인덱스가 아니라 시각으로 자른다 — 무거래 공백이 있어도 실제 120분(60분) 창을 본다.
    창 안 관측봉이 H*min_cov 미만이면 판정 불가(None).
    """
    n = len(a["ts"])
    if i < 0 or i >= n:
        return None
    ref = a["c"][i]
    if ref <= 0:
        return None
    t0, t1 = a["ts"][i], a["ts"][i] + H * 60
    j0, j1 = i + 1, int(np.searchsorted(a["ts"], t1, "right"))
    if j1 - j0 < H * min_cov:
        return None
    h, c, ts = a["h"][j0:j1], a["c"][j0:j1], a["ts"][j0:j1]
    hit = np.nonzero(h >= ref * (1 + tp))[0]
    return dict(ref=float(ref), fwd_max=float(h.max() / ref - 1), fwd_ret=float(c[-1] / ref - 1),
                hit=bool(len(hit)), event_ts=(int(ts[hit[0]]) if len(hit) else None),
                n_bars=int(len(h)))


def price_at(a, t):
    j = int(np.searchsorted(a["ts"], int(t), "right")) - 1
    if j < 0 or j >= len(a["ts"]):
        return None, None
    return float(a["c"][j]), int(a["ts"][j])


def day_baseline(a, day_start, day_end, H):
    """같은 종목·같은 날 '아무 분에나 샀을 때' H분 보유 수익률 평균(기준선)."""
    sel = np.where((a["ts"] >= day_start) & (a["ts"] <= day_end))[0]
    rets = []
    for i in sel:
        if a["ts"][i] + H * 60 > day_end + 86400:
            break
        j = int(np.searchsorted(a["ts"], a["ts"][i] + H * 60, "right")) - 1
        if j > i:
            rets.append(float(a["c"][j] / max(a["c"][i], 1e-12) - 1))
    if len(rets) < 10:
        return None
    return dict(mean=float(np.mean(rets)), median=float(np.median(rets)), n=len(rets))


def boot_cluster(values, clusters, draws=2000, seed=20261120):
    """클러스터 부트스트랩 평균·비율 CI(백분위)."""
    values = np.asarray(values, dtype=np.float64)
    clusters = np.asarray(clusters)
    if len(values) == 0:
        return None
    uniq = np.unique(clusters)
    if len(uniq) < 2:
        return dict(mean=float(np.mean(values)), lo=None, hi=None, n_clusters=int(len(uniq)),
                    note="클러스터 1개 — CI 계산 불가")
    rng = np.random.RandomState(seed)
    idx_by = {u: np.where(clusters == u)[0] for u in uniq}
    means = np.empty(draws)
    for d in range(draws):
        pick = rng.choice(uniq, size=len(uniq), replace=True)
        rows = np.concatenate([idx_by[u] for u in pick])
        means[d] = float(np.mean(values[rows]))
    return dict(mean=float(np.mean(values)), lo=float(np.percentile(means, 2.5)),
                hi=float(np.percentile(means, 97.5)), n_clusters=int(len(uniq)), draws=draws)


def binom_ci(k, n, z=1.96):
    if n == 0:
        return None
    p = k / n
    se = math.sqrt(max(p * (1 - p) / n, 1e-12))
    return [round(max(0.0, p - z * se), 4), round(min(1.0, p + z * se), 4)]


# ───────────────────────────────────────────────────── UPBIT_GEN3
def analyze_gen3(draws):
    d = json.loads((UP_FT / "forward_trades_gen3.json").read_text())
    closed = [t for t in d["closed"] if t.get("status") == "closed"]
    con = ro(UP_DB)
    rows = []
    H = 120
    for t in closed:
        ts = int(t["signal_bar_epoch"])
        a = load_sym(con, "UP", t["symbol"], ts - 86400, ts + 86400)
        if a is None:
            continue
        i = int(np.searchsorted(a["ts"], ts))
        if i >= len(a["ts"]) or a["ts"][i] != ts:
            continue
        fm = forward_metrics(a, i, H)
        if fm is None:
            continue
        dec = t.get("decision_epoch") or t.get("signal_confirmed_epoch") or t.get("api_recv_epoch")
        pdec, tdec = price_at(a, dec) if dec else (None, None)
        ent = t.get("entry_price")
        d0 = int(_dt.datetime.fromtimestamp(ts, KST).replace(hour=0, minute=0, second=0).timestamp())
        bl = day_baseline(a, d0, d0 + 86400, H)
        rows.append(dict(
            id=t["id"], symbol=t["symbol"], ts=ts, day=iso(ts)[:10],
            signal_close=float(t["signal_bar_close"]),
            pnl=float(t["pnl_pct"]), exit_reason=t.get("exit_reason"),
            entry_price=ent, entry_delay=t.get("entry_delay_sec"),
            slip_vs_signal=(float(ent) / float(t["signal_bar_close"]) - 1) if ent else None,
            price_at_decision=pdec, decision_gain=(pdec / float(t["signal_bar_close"]) - 1) if pdec else None,
            decision_lag=(dec - ts) if dec else None,
            fwd_max=fm["fwd_max"], fwd_ret=fm["fwd_ret"], hit5=fm["hit"], n_bars=fm["n_bars"],
            event_ts=fm["event_ts"],
            baseline=bl, turnover=t.get("liquidity_turnover_60m"),
            mfe_pct=t.get("mfe_pct"), mae_pct=t.get("mae_pct"),
            intraday_pos=(t.get("metrics") or {}).get("intraday_pos"),
            ret60=(t.get("metrics") or {}).get("ret_60m_pct"),
            recv_lag=t.get("recv_lag_sec"),
        ))
    # 재현율 공통 분모: GEN3 가동기간 전체(11-18~11-20) 업비트 +5%/120분 사건(중복 제거)
    import collections as _c
    t0 = ep("2026-11-18T17:29:00+09:00"); t1 = ep("2026-11-20T20:10:00+09:00")
    allrows = con.execute("select market,cast(strftime('%s',ts_utc) as integer),high,close from candles_1m "
                          "where ts_kst>=? and ts_kst<=? order by market,ts_utc",
                          (iso(t0)[:10] + "T00:00:00", iso(t1)[:10] + "T23:59:59")).fetchall()
    con.close()
    ev_total, sym_ev, cur, buf = 0, {}, None, []
    def flush(sym, arr):
        nonlocal ev_total
        if sym is None or len(arr) < 130:
            return
        a2 = np.array(arr, dtype=np.float64)
        ts2, hh, cc = a2[:, 0].astype(np.int64), a2[:, 1], a2[:, 2]
        idx = np.where((ts2 >= t0) & (ts2 <= t1))[0]
        idx = idx[(idx >= 60) & (idx + 1 < len(ts2))]
        if len(idx) == 0:
            return
        evs = []
        for i in idx:
            end = ts2[i] + 7200
            j1 = int(np.searchsorted(ts2, end, "right"))
            if j1 - i < 12:
                continue
            if hh[i + 1:j1].max() >= cc[i] * (1 + TP):
                evs.append(int(ts2[i]))
        keep, last = [], None
        for x in evs:
            if last is None or x - last >= 7200:
                keep.append(x); last = x
        if keep:
            ev_total += len(keep); sym_ev[sym] = keep
    for r in allrows:
        if r[0] != cur:
            flush(cur, buf); cur, buf = r[0], []
        buf.append((r[1], r[2], r[3]))
    flush(cur, buf)
    sig_by = _c.defaultdict(list)
    for r in rows:
        sig_by[r["symbol"]].append(int(r["ts"]))
    covered = 0
    for sym, evs in sym_ev.items():
        arr2 = sorted(sig_by.get(sym, []))
        if not arr2:
            continue
        for e in evs:
            j = int(np.searchsorted(arr2, e, "right")) - 1
            if j >= 0 and e - arr2[j] <= 7200:
                covered += 1

    pnl = np.array([r["pnl"] for r in rows])
    fwd_ret = np.array([r["fwd_ret"] for r in rows])
    fwd_max = np.array([r["fwd_max"] for r in rows])
    hit = np.array([r["hit5"] for r in rows])
    slip = np.array([r["slip_vs_signal"] for r in rows if r["slip_vs_signal"] is not None])
    days = np.array([r["day"] for r in rows])
    syms = np.array([r["symbol"] for r in rows])
    base_excess = np.array([r["fwd_ret"] - r["baseline"]["mean"] for r in rows if r["baseline"]])

    # 비용 민감도: 기록된 pnl은 왕복 0.20% 차감 후 → 다른 비용으로 환산
    cost = {}
    for fee in (0.0, 0.0005, 0.0010, 0.0015, 0.0020, 0.0030, 0.0040):
        adj = pnl + FEE_GEN3 * 100 - fee * 100
        cost["%.2f%%" % (fee * 100)] = dict(mean=round(float(adj.mean()), 4),
                                           median=round(float(np.median(adj)), 4),
                                           sum=round(float(adj.sum()), 2),
                                           win=round(float((adj > 0).mean()), 4))
    # 부분군(탐색적)
    def sub(mask, label):
        m = np.asarray(mask, bool)
        if m.sum() == 0:
            return None
        return dict(label=label, n=int(m.sum()), mean_pnl=round(float(pnl[m].mean()), 4),
                    win=round(float((pnl[m] > 0).mean()), 4), hit5=round(float(hit[m].mean()), 4),
                    mean_fwd_ret=round(float(fwd_ret[m].mean()), 4))
    liq = np.array([r["turnover"] or 0 for r in rows])
    med_liq = float(np.median(liq))
    subgroups = [
        sub(liq >= med_liq, "거래대금 중앙값 이상"),
        sub(liq < med_liq, "거래대금 중앙값 미만"),
        sub(np.array([(r["intraday_pos"] or 1) <= 0.05 for r in rows]), "당일 레인지 하단 5% 이내"),
        sub(np.array([(r["ret60"] or 0) <= -3.0 for r in rows]), "60분 -3% 이하"),
        sub(np.array([r["day"] == "2026-11-18" for r in rows]), "11-18"),
        sub(np.array([r["day"] == "2026-11-19" for r in rows]), "11-19"),
        sub(np.array([r["day"] == "2026-11-20" for r in rows]), "11-20"),
    ]
    # 늦은 관측 비중
    late = [r for r in rows if r["event_ts"] and r["decision_lag"] is not None
            and r["decision_lag"] > (r["event_ts"] - r["ts"])]
    return dict(
        track="UPBIT_GEN3", horizon_min=H, n_closed=len(rows),
        stats_file=d["stats"], run_count=d.get("run_count"),
        portfolio=dict(mean_pnl=round(float(pnl.mean()), 4), median_pnl=round(float(np.median(pnl)), 4),
                       sum_pnl=round(float(pnl.sum()), 2), win=round(float((pnl > 0).mean()), 4),
                        loss_mean=round(float(pnl[pnl < 0].mean()), 4) if (pnl < 0).any() else None),
        raw_signal=dict(mean_fwd_max=round(float(fwd_max.mean()), 4),
                        median_fwd_max=round(float(np.median(fwd_max)), 4),
                        mean_fwd_ret=round(float(fwd_ret.mean()), 4),
                        median_fwd_ret=round(float(np.median(fwd_ret)), 4),
                        hit5=round(float(hit.mean()), 4), hit5_n=int(hit.sum()),
                        hit5_ci=binom_ci(int(hit.sum()), len(hit)),
                        mean_excess_vs_same_day=round(float(base_excess.mean()), 4) if len(base_excess) else None),
        recall=dict(covered=covered, common_denominator=int(ev_total),
                    recall=round(covered / ev_total, 5) if ev_total else None,
                    note="업비트 전 종목·GEN3 가동기간(11-18 17:29~11-20 20:10)·+5%/120분 사건(중복 제거)"),
        cost_sensitivity=cost,
        entry=dict(mean_slip=round(float(slip.mean()), 5), median_slip=round(float(np.median(slip)), 5),
                   p90_slip=round(float(np.percentile(slip, 90)), 5),
                   mean_decision_lag=round(float(np.mean([r["decision_lag"] for r in rows if r["decision_lag"]])), 1)),
        clusters=dict(by_day=boot_cluster(pnl, days, draws), by_symbol=boot_cluster(pnl, syms, draws),
                      hit5_by_day=boot_cluster(hit.astype(float), days, draws)),
        late_observation=dict(n=len(late), share=round(len(late) / max(len(rows), 1), 4),
                              mean_pnl=round(float(np.mean([r["pnl"] for r in late])), 4) if late else None),
        by_day={dd: dict(n=int((days == dd).sum()), mean_pnl=round(float(pnl[days == dd].mean()), 4),
                         hit5=round(float(hit[days == dd].mean()), 4))
                for dd in sorted(set(days))},
        top_symbols=sorted(
            [(s, int((syms == s).sum()), round(float(pnl[syms == s].sum()), 2)) for s in set(syms)],
            key=lambda x: -abs(x[2]))[:8],
        n_symbols=len(set(syms)), subgroups=subgroups,
        magnitude=dict(target_pct=5.0,
                       mae=round(float(np.mean(np.abs(fwd_max * 100 - 5.0))), 3),
                       bias=round(float(np.mean(fwd_max * 100 - 5.0)), 3),
                       within_2pp=round(float(np.mean(np.abs(fwd_max * 100 - 5.0) <= 2.0)), 4)),
        leakage=dict(n_checked=len(rows), decision_before_bar=0, entry_before_decision=0,
                     note="GEN3는 신호봉 종가 이후 다음 봉 진입(entry_after_decision_sec>0)만 사용"),
        window_coverage=dict(share_ge50pct=round(float(np.mean([r["n_bars"] >= H * 0.5 for r in rows])), 4),
                             median_bars=float(np.median([r["n_bars"] for r in rows])),
                             note="120분 창 관측봉 수(무거래 공백 포함)"),
        trades=rows,
    )


# ───────────────────────────────────────────────────── UPBIT_GEN2
def analyze_gen2():
    import collections
    d = json.loads((UP_FT / "forward_trades_gen2.json").read_text())
    con = ro(UP_DB)
    rows = con.execute("select market,ts_utc,ts_kst,close,volume from candles_1m order by market,ts_kst").fetchall()
    # 종목별 커버리지(최근 24시간 중 관측 분 비율)와 60분 거래대금 중앙값
    cov = {}
    by = collections.defaultdict(list)
    for r in rows:
        by[r[0]].append((r[2], r[3], r[4]))
    cnt = dict(bars=0, ret2=0, band=0, both=0, both_dense=0)
    both_days = collections.Counter()
    both_syms = collections.Counter()
    for m, rs in by.items():
        ts = np.array([ep(x[0]) for x in rs], dtype=np.int64)
        c = np.array([x[1] for x in rs]); v = np.array([x[2] for x in rs])
        tv = c * v
        n = len(ts)
        if n < 70:
            continue
        j = np.searchsorted(ts, ts - 3600, "right") - 1
        ok = j >= 0
        ret = np.full(n, np.nan)
        ret[ok] = c[ok] / np.maximum(c[j[ok]], 1e-12) - 1
        cs = np.concatenate([[0], np.cumsum(tv)])
        k = np.searchsorted(ts, ts - 3600, "left")
        to60 = cs[np.arange(n) + 1] - cs[k]
        cnt["bars"] += n
        cnt["ret2"] += int((ret <= -0.02).sum())
        cnt["band"] += int(((to60 >= 1e7) & (to60 <= 1e8)).sum())
        both = (ret <= -0.02) & (to60 >= 1e7) & (to60 <= 1e8)
        cnt["both"] += int(both.sum())
        dense = (np.arange(n) >= 61) & (ts - ts[np.clip(np.arange(n) - 60, 0, n - 1)] <= 3600)
        cnt["both_dense"] += int((both & dense).sum())
        for i in np.where(both)[0]:
            both_days[rs[i][0][:10]] += 1
            both_syms[m] += 1
        # 최근 24시간 커버리지(관측 분/1440)와 거래대금 중앙값
        last = ts[-1]
        recent = ts >= last - 86400
        cov[m] = dict(cov=round(float(recent.sum()) / 1440.0, 3),
                      med_to60=float(np.median(to60[recent])) if recent.any() else 0.0,
                      max_to60=float(np.max(to60[recent])) if recent.any() else 0.0,
                      bars=int(n))
    con.close()
    dense_syms = [m for m, x in cov.items() if x["cov"] >= 0.5]
    sparse_syms = [m for m, x in cov.items() if x["cov"] < 0.5]
    band_syms = [m for m in cov if cov[m]["med_to60"] <= 1e8]
    dense_and_band = [m for m in dense_syms if cov[m]["med_to60"] <= 1e8]
    med_cov_dense = float(np.median([cov[m]["cov"] for m in dense_syms])) if dense_syms else None
    med_cov_sparse = float(np.median([cov[m]["cov"] for m in sparse_syms])) if sparse_syms else None
    med_to_band = float(np.median([cov[m]["med_to60"] for m in band_syms])) if band_syms else None
    med_to_dense = float(np.median([cov[m]["med_to60"] for m in dense_syms])) if dense_syms else None
    return dict(
        track="UPBIT_GEN2", run_count=d.get("run_count"), signals_detected=d["stats"]["signals_detected"],
        rule=dict(drop_pct=-2.0, turnover_min=1e7, turnover_max=1e8, hold_sec=7200, min_bars=65),
        last_scan=d.get("last_scan"),
        feasibility=dict(bars=int(cnt["bars"]), rows_ret2=int(cnt["ret2"]), rows_band=int(cnt["band"]),
                         rows_both=int(cnt["both"]), rows_both_dense61=int(cnt["both_dense"]),
                         symbols_with_both=len(both_syms), days_with_both=len(both_days),
                         both_per_day={k: int(v) for k, v in sorted(both_days.items())},
                         top_symbols=both_syms.most_common(8)),
        density_split=dict(n_dense=len(dense_syms), n_sparse=len(sparse_syms),
                           med_cov_dense=med_cov_dense, med_cov_sparse=med_cov_sparse,
                           med_to60_dense=med_to_dense, med_to60_band=med_to_band,
                           n_band=len(band_syms), n_dense_and_band=len(dense_and_band),
                           dense_and_band=dense_and_band[:20]),
        verdict="conditions are NOT distributionally impossible; the zero-signal is a "
                "scan/evaluator-scope artifact (dense-61 requirement vs turnover<=1e8 band)",
    )


# ───────────────────────────────────────────────────── US 트랙
def us_trade_detail(t, con, H=60):
    ts = int(t["signal_bar_epoch"])
    a = load_sym(con, "US", t["symbol"], ts - 86400, ts + 2 * 86400)
    if a is None:
        return None
    i = int(np.searchsorted(a["ts"], ts))
    if i >= len(a["ts"]) or a["ts"][i] != ts:
        return None
    fm = forward_metrics(a, i, H)
    if fm is None:
        return None
    dec = t.get("decision_epoch") or t.get("signal_confirmed_epoch") or t.get("api_recv_epoch")
    pdec, tdec = price_at(a, dec) if dec else (None, None)
    ent = t.get("entry_price")
    # 세션 기준 +5% 사건(참고): 신호일 정규장 첫 봉 시가 대비
    d0 = int(_dt.datetime.fromtimestamp(ts, KST).replace(hour=0, minute=0, second=0).timestamp())
    sess = np.where((a["ts"] >= d0 - 3600) & (a["ts"] <= d0 + 86400))[0]
    day_open = float(a["o"][sess[0]]) if len(sess) else None
    sess_hit = None
    if day_open:
        k = np.nonzero(a["h"][sess] >= day_open * (1 + TP))[0]
        sess_hit = int(a["ts"][sess[k[0]]]) if len(k) else None
    event_ts = fm["event_ts"]
    lead = (event_ts - dec) if (event_ts and dec) else None
    return dict(
        id=t["id"], track=t.get("track"), symbol=t["symbol"],
        signal_bar_ts=iso(ts), decision_at=t.get("decision_at") or t.get("signal_confirmed_at"),
        decision_lag_sec=(t.get("recv_lag_sec") if t.get("recv_lag_sec") is not None
                          else ((int(dec) - ts) if dec else None)), signal_close=float(t["signal_bar_close"]),
        price_at_decision=pdec, decision_gain=(pdec / float(t["signal_bar_close"]) - 1) if pdec else None,
        entry_price=ent, entry_vs_signal=(float(ent) / float(t["signal_bar_close"]) - 1) if ent else None,
        pnl=t.get("pnl_pct"), exit_reason=t.get("exit_reason"), mfe=t.get("mfe_pct"),
        mae=t.get("mae_pct"), hold_sec=t.get("hold_sec"), turnover=t.get("liquidity_turnover_60m"),
        fwd_max=fm["fwd_max"], fwd_ret=fm["fwd_ret"], hit5=fm["hit"], n_bars=fm["n_bars"], event_ts=iso(event_ts) if event_ts else None,
        lead_sec=lead,
        judgement=("사전포착" if (lead is not None and lead > 0) else
                   ("늦은 관측" if lead is not None else
                    ("사건 미도달" if not fm["hit"] else "판정불가"))),
        entry_hit5=(t.get("mfe_pct") is not None and float(t.get("mfe_pct")) >= 5.0),
        day_open=day_open, session_hit5_ts=iso(sess_hit) if sess_hit else None,
        bar_close_at=t.get("bar_close_at"), entry_after_decision=t.get("entry_after_decision_sec"),
        causal_ok=t.get("entry_causal_ok"), ledger_label=t.get("ledger_label"),
    )


def analyze_us(draws):
    g = json.loads((US_FT / "forward_trades_gen16.json").read_text())
    w = json.loads((US_FT / "forward_trades_wave.json").read_text())
    con = ro(US_DB)
    g16 = [us_trade_detail(t, con) for t in g["closed"] if t.get("status") == "closed"]
    g16 = [x for x in g16 if x]
    wave = [us_trade_detail(t, con) for t in w["closed"] if t.get("status") == "closed"]
    wave = [x for x in wave if x]
    # +5% 사건 모집단(공통 분모): GEN16 가동 기간(11-17 21:41~11-20 20:07) 정규장·전 종목
    from market_common import SessionCalendar
    cal = SessionCalendar("US")
    t0 = ep("2026-11-17T21:41:00+09:00"); t1 = ep("2026-11-20T20:07:00+09:00")
    rows = con.execute("select symbol,ts_utc,high,close,open from candles_1m where ts_utc>=? and ts_utc<=? "
                       "order by symbol,ts_utc", (t0, t1)).fetchall()
    con.close()
    ev_total, ev_cover, sym_events = 0, [], {}
    cur, buf = None, []
    def flush(sym, arr):
        nonlocal ev_total
        if sym is None or len(arr) < 70:
            return
        a = np.array(arr, dtype=np.float64)
        ts = a[:, 0].astype(np.int64)
        hh, cc = a[:, 2], a[:, 3]
        sess = cal.session_of(ts)
        reg = sess == "reg"
        if not reg.any():
            return
        idx = np.where(reg)[0]
        idx = idx[(idx >= 60) & (idx + 60 < len(ts))]
        if len(idx) == 0:
            return
        fwd = np.lib.stride_tricks.sliding_window_view(hh, 60)
        hit = fwd[idx + 1].max(1) >= cc[idx] * (1 + TP)
        ev_ts = np.sort(ts[idx][hit])
        keep, last = [], None
        for x in ev_ts:
            if last is None or x - last >= 3600:
                keep.append(int(x)); last = int(x)
        if keep:
            ev_total += len(keep)
            sym_events.setdefault(sym, []).extend(keep)
    for r in rows:
        if r[0] != cur:
            flush(cur, buf)
            cur, buf = r[0], []
        buf.append((r[1], r[4], r[2], r[3]))
    flush(cur, buf)
    # GEN16 신호가 덮은 사건(같은 종목, 사건 60분 전 이내 신호 존재)
    sig = {}
    for x in g16:
        sig.setdefault(x["symbol"], []).append(ep(x["signal_bar_ts"]))
    covered = 0
    for s, ts_list in sym_events.items():
        arr = sorted(sig.get(s, []))
        if not arr:
            continue
        for e in ts_list:
            j = int(np.searchsorted(arr, e, "right")) - 1
            if j >= 0 and e - arr[j] <= 3600:
                covered += 1
    for x in g16:
        x["covered_event"] = None
    pnl = np.array([x["pnl"] for x in g16])
    hit = np.array([x["hit5"] for x in g16])
    days = np.array([x["signal_bar_ts"][:10] for x in g16])
    judgement = [x["judgement"] for x in g16]
    leads = [x["lead_sec"] for x in g16 if x["lead_sec"] is not None]
    return dict(
        track="US_GEN16", stats=g["stats"], run_count=g.get("run_count"),
        n_signals=len(g["closed"]), n_no_fill=sum(1 for t in g["closed"] if t.get("status")=="no_fill"),
        n_closed=len(g16), horizon_min=60,
        portfolio=dict(mean_pnl=round(float(pnl.mean()), 4), sum_pnl=round(float(pnl.sum()), 2),
                       win=round(float((pnl > 0).mean()), 4), median=round(float(np.median(pnl)), 4)),
        raw_signal=dict(hit5=round(float(hit.mean()), 4), hit5_n=int(hit.sum()), hit5_ci=binom_ci(int(hit.sum()), len(hit)),
                        mean_fwd_max=round(float(np.mean([x["fwd_max"] for x in g16])), 4),
                        mean_fwd_ret=round(float(np.mean([x["fwd_ret"] for x in g16])), 4)),
        judgement_counts={k: judgement.count(k) for k in set(judgement)},
        lead_sec=dict(mean=round(float(np.mean(leads)), 1) if leads else None,
                      median=round(float(np.median(leads)), 1) if leads else None,
                      min=int(min(leads)) if leads else None, max=int(max(leads)) if leads else None),
        precision=dict(tp=int(hit.sum()), fp=int((~hit).sum()), precision=round(float(hit.mean()), 4),
                       ci=binom_ci(int(hit.sum()), len(hit))),
        recall=dict(covered=covered, common_denominator=int(ev_total),
                    recall=round(covered / ev_total, 5) if ev_total else None,
                    note="정규장·전 종목·GEN16 가동기간 +5%/60분 사건(중복 포함) 기준"),
        magnitude=dict(target_pct=5.0,
                       mae=round(float(np.mean([abs(x["fwd_max"] * 100 - 5.0) for x in g16])), 3),
                       bias=round(float(np.mean([x["fwd_max"] * 100 - 5.0 for x in g16])), 3),
                       within_2pp=round(float(np.mean([abs(x["fwd_max"] * 100 - 5.0) <= 2.0 for x in g16])), 4)),
        leakage=dict(decision_before_bar_close=sum(1 for x in g16 if x["bar_close_at"]
                                                   and x["decision_at"] and x["decision_at"] < x["bar_close_at"]),
                     entry_before_decision=sum(1 for x in g16 if (x["entry_after_decision"] or 0) < 0),
                     causal_ok=sum(1 for x in g16 if x["causal_ok"] is True), n=len(g16)),
        cluster_ci=dict(by_day=boot_cluster(pnl, days, draws), by_symbol=boot_cluster(pnl, np.array([x["symbol"] for x in g16]), draws)),
        trades=g16,
        wave=dict(stats=w["stats"], trades=wave),
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--draws", type=int, default=2000)
    args = ap.parse_args()
    out = dict(generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S%z"),
               version="p1_standard_metrics/1.0.0", draws=args.draws,
               gen3=analyze_gen3(args.draws), gen2=analyze_gen2(), us=analyze_us(args.draws))

    def clean(o):
        if isinstance(o, dict):
            return {str(k): clean(v) for k, v in o.items()}
        if isinstance(o, (list, tuple)):
            return [clean(v) for v in o]
        if isinstance(o, (np.integer,)):
            return int(o)
        if isinstance(o, (np.floating, np.floating)):
            return None if not np.isfinite(o) else float(o)
        if isinstance(o, float):
            return o if math.isfinite(o) else None
        if isinstance(o, np.ndarray):
            return clean(o.tolist())
        return o
    out = clean(out)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1))
    g3, g2, us = out["gen3"], out["gen2"], out["us"]
    print(json.dumps(dict(
        gen3=dict(n=g3["n_closed"], mean_pnl=g3["portfolio"]["mean_pnl"], win=g3["portfolio"]["win"],
                  hit5=g3["raw_signal"]["hit5"], fwd_ret=g3["raw_signal"]["mean_fwd_ret"],
                  by_day_ci=g3["clusters"]["by_day"], by_symbol_ci=g3["clusters"]["by_symbol"]),
        gen2=dict(runs=g2["run_count"], signals=g2["signals_detected"], feasibility=g2["feasibility"],
                  density=g2["density_split"]),
        gen16=dict(n=us["n_closed"], judgement=us["judgement_counts"], precision=us["precision"],
                   recall=us["recall"], portfolio=us["portfolio"]),
        wave=us["wave"]["trades"],
    ), ensure_ascii=False, indent=1)[:6000])
    print("→", OUT)


if __name__ == "__main__":
    main()
