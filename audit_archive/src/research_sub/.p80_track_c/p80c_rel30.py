#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙C 5항 — rel30 동일 알림예산 경쟁(일일 상한 3·10·30건).

같은 시장·기간·종목군·쿨다운(1,800초)·대응지연(2분, 공통)·일일 알림 상한에서
① 기존 공식(P1~P5+B_GEN3) ② rel30 단독 ③ 진입 필터 단독 ④ 결합 을 비교한다.
선택은 **인과적**이다: 점수 임계값은 학습기간에서 고정하고, 검증일에는 시간순으로 예산이
남아 있을 때만 발송한다(장 마감 후 하루 최고점 사후 선택 없음).

사용: python3 p80c_rel30.py UP|KR|US
산출: out/rel30_<MK>.json
"""
from __future__ import annotations

import glob
import json
import os
import sys

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p80c_core as K  # noqa: E402
import p80c_lib as L  # noqa: E402
from p80c_models import DS, fit_fold, nmean  # noqa: E402

OUT = L.OUT
P79D = "<WORKSPACE>/research/.p79_track_d/out"
EXIST = ["P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT",
         "P5_QB_REL", "B_GEN3"]
BASE_RATE = {"UP": 0.02819, "KR": 0.01713, "US": 0.00495}   # 79차 트랙D 측정(관측가능 봉 기저)
CAPS = [3, 10, 30]
OFF = {"UP": 9 * 3600, "KR": 9 * 3600, "US": -5 * 3600}


def load_events(market):
    tag = "UP90" if market == "UP" else market
    fs = sorted(glob.glob(f"{P79D}/events_{tag}_*.parquet"))
    d = pl.concat([pl.read_parquet(f, columns=["symbol", "ts", "th", "elig"])
                   for f in fs], how="diagonal_relaxed")
    d = d.filter(pl.col("th") == 5.0)
    day = ((d["ts"] + OFF[market]) // 86400).cast(pl.Int64)
    return pl.DataFrame(dict(symbol=d["symbol"], ts=d["ts"].cast(pl.Int64),
                             elig=d["elig"].cast(pl.Int64), day=day))


def alert_schedule(sub, score, thr, cap):
    """일일 상한 하의 인과적 발송 목록: 점수≥thr, 시간순, 하루 cap건."""
    ts = np.asarray(sub, np.int64) if not hasattr(sub, "c") else sub["ts"].astype(np.int64)
    day = (ts + OFF_CUR) // 86400
    score = np.asarray(score, float)
    cnt = {}
    sent = []
    for i in np.argsort(ts, kind="stable"):     # 시간순(인과): 그 시점에 이미 아는 것만 사용
        d = int(day[i])
        if score[i] < thr:
            continue
        if cnt.get(d, 0) >= cap:
            continue
        cnt[d] = cnt.get(d, 0) + 1
        sent.append(int(i))
    return np.array(sent, int)


OFF_CUR = 9 * 3600


def main():
    global OFF_CUR
    market = sys.argv[1]
    OFF_CUR = OFF[market]
    c = L.COST[market]
    # 후보
    d = L.load_cand(market)
    d = DS.from_pl(d)
    d = d.with_col("day", d["day"].astype(int))
    fam = np.array([str(x) for x in d["family"]], dtype=object)
    filled = np.nan_to_num(d["x_filled"], nan=0).astype(int)
    d = d.with_col("filled", filled)
    d = d.with_col("net", d["x_gross"] - c)
    ok = (d["x_h120_ok"] == 1).astype(int)
    d = d.with_col("ok", ok)
    d = d.with_col("reason", np.array([str(x) for x in d["x_exit_reason"]], dtype=object))
    d = d.with_col("low", np.where(ok == 1, (d["x_h120_fmax"] < 1.0).astype(float), np.nan))
    # 저상승 확률: B_GEN3로 학습(폴드 고정) 후 전 후보에 적용
    days = sorted(int(x) for x in np.unique(d["day"]))
    folds = L.folds_for(market, days)
    if market == "UP":
        train_days, test_days = days[:60], days[60:]
    else:
        k = max(1, int(round(len(days) * 0.6)))
        train_days, test_days = days[:k], days[k:]
    is_bg = fam == "B_GEN3"
    tr = d.subset(is_bg & np.isin(d["day"], train_days))
    sc = fit_fold(tr, d, list(K.FEATS), c)
    d = d.with_col("p_low", sc["p_low"])
    d = d.with_col("e_net", sc["e_net"])
    test = np.isin(d["day"], test_days)
    res = dict(market=market, cost_pct=c, caps=CAPS,
               train_days=len(train_days), test_days=len(test_days),
               train_first=L.day_str(market, train_days[0]), train_last=L.day_str(market, train_days[-1]),
               test_first=L.day_str(market, test_days[0]), test_last=L.day_str(market, test_days[-1]),
               base_rate_5=BASE_RATE[market],
               n_candidates_by_family={f: int((fam == f).sum()) for f in EXIST + ["REL30", "N1_LOWVOL_INFLOW"]})
    # 급등 사건(검증기간)
    ev = load_events(market)
    ev_te = ev.filter(pl.col("day").is_in([int(x) for x in test_days]))
    ev_sym = ev_te["symbol"].to_numpy()
    ev_ts = ev_te["ts"].to_numpy().astype(np.int64)
    ev_elig = ev_te["elig"].to_numpy()
    res["events"] = dict(all=int(len(ev_ts)), observable=int(ev_elig.sum()),
                         days=int(len(test_days)))
    # 공식별 후보 집합
    exist_mask = np.isin(fam, EXIST)
    formulas = {
        "EXIST": (exist_mask, None),
        "EXIST_FILTER": (exist_mask & (d["p_low"] < 0.5), None),
        "REL30": (fam == "REL30", d["rel30"]),
        "REL30_FILTER": ((fam == "REL30") & (d["p_low"] < 0.5), d["rel30"]),
    }
    # 같은 종목·같은 시각 중복 제거(기존 공식 다중 패턴)
    for name, (mask, score) in formulas.items():
        idx = np.flatnonzero(mask)
        key = {}
        keep = []
        for i in idx:
            k = (str(d["symbol"][i]), int(d["ts"][i]))
            if k in key:
                continue
            key[k] = 1
            keep.append(i)
        keep = np.array(keep, int)
        tr_i = keep[np.isin(d["day"][keep], train_days)]
        te_i = keep[np.isin(d["day"][keep], test_days)]
        if score is None:
            sc_all = np.zeros(d.n)
        else:
            sc_all = np.nan_to_num(d["rel30"], nan=-1e9)
        # 학습기간에서 일일 상한별 점수 임계값 고정
        res[name] = dict(n_train=int(len(tr_i)), n_test=int(len(te_i)), caps={})
        for cap in CAPS:
            if score is None:
                thr = -np.inf
            else:
                s_tr = sc_all[tr_i]
                # 하루 cap건을 목표로 하는 분위 임계값(학습기간, 인과적)
                n_days_tr = len(np.unique(d["day"][tr_i]))
                target = min(len(s_tr), cap * n_days_tr)
                thr = float(np.quantile(s_tr, max(0.0, 1.0 - target / max(len(s_tr), 1)))) if len(s_tr) else np.inf
            sent = alert_schedule(d["ts"][te_i], sc_all[te_i], thr, cap)
            sent_global = te_i[sent] if len(sent) else np.array([], int)
            m = eval_alerts(d, sent_global, ev_sym, ev_ts, ev_elig, test_days, c, cap)
            m["thr"] = None if score is None else round(thr, 3)
            res[name]["caps"][str(cap)] = m
            print(f"[{market}] {name} cap={cap} alerts={m['n_alerts']} cap_rate={m['capture_observable']} "
                  f"prec={m['precision']} net/alert={m['net_per_alert']}", flush=True)
    # 기존 대비 개선
    comp = {}
    for cap in CAPS:
        base = res["EXIST"]["caps"][str(cap)]
        for name in ("EXIST_FILTER", "REL30", "REL30_FILTER"):
            x = res[name]["caps"][str(cap)]
            comp[f"{name}_cap{cap}"] = dict(
                d_capture_all_pp=_pp(x["capture_all"], base["capture_all"]),
                d_capture_obs_pp=_pp(x["capture_observable"], base["capture_observable"]),
                d_precision_pp=_pp(x["precision"], base["precision"]),
                precision_ratio=_ratio(x["precision"], base["precision"]),
                capture_obs_ratio=_ratio(x["capture_observable"], base["capture_observable"]),
                d_net_per_alert=_diff(x["net_per_alert"], base["net_per_alert"]))
    res["vs_existing"] = comp
    # 저상승 모델 요약
    res["lowsurge_model"] = dict(train_days=len(train_days), p_low_train_mean=round(float(np.nanmean(
        d["p_low"][np.isin(d["day"], train_days) & is_bg])), 4))
    json.dump(res, open(f"{OUT}/rel30_{market}.json", "w"), ensure_ascii=False, indent=1, default=str)
    print(f"[{market}] rel30 done")


def _pp(a, b):
    return None if a is None or b is None else round((a - b) * 100, 3)


def _ratio(a, b):
    return None if a is None or b is None or b == 0 else round(a / b, 3)


def _diff(a, b):
    return None if a is None or b is None else round(a - b, 4)


def eval_alerts(d, idx, ev_sym, ev_ts, ev_elig, test_days, c, cap):
    """발송 목록 → 포착률(3분모)·적중률·건당 순손익."""
    n_days = len(test_days)
    if len(idx) == 0:
        return dict(n_alerts=0, alerts_per_day=0.0, captured_all=0, capture_all=0.0,
                    captured_observable=0, capture_observable=0.0, precision=None, lift=None,
                    net_per_alert=None, n_filled=0)
    import bisect
    sym = np.array([str(d["symbol"][i]) for i in idx], dtype=object)
    ts = np.array([int(d["ts"][i]) for i in idx], np.int64)
    ev_by_sym, al_by_sym = {}, {}
    for s, t in zip(ev_sym, ev_ts):
        ev_by_sym.setdefault(str(s), []).append(int(t))
    for s, t in zip(sym, ts):
        al_by_sym.setdefault(str(s), []).append(int(t))
    for v in ev_by_sym.values():
        v.sort()
    for v in al_by_sym.values():
        v.sort()
    captured = np.zeros(len(ev_ts), bool)
    for e, (s, te) in enumerate(zip(ev_sym, ev_ts)):
        lst = al_by_sym.get(str(s))
        if not lst:
            continue
        j = bisect.bisect_right(lst, int(te)) - 1
        if j >= 0 and int(te) - lst[j] <= 3600:
            captured[e] = True
    alert_hit = np.zeros(len(ts), bool)
    for i, (s, t) in enumerate(zip(sym, ts)):
        lst = ev_by_sym.get(str(s))
        if not lst:
            continue
        j = bisect.bisect_right(lst, int(t))
        if j < len(lst) and lst[j] - int(t) <= 3600:
            alert_hit[i] = True
    obs = ev_elig == 1
    # 순손익(알림 1건당): C_new 체결분의 TP2/SL1.5/120(비용 1회)
    net = d["net"][idx].astype(float)
    filled = d["filled"][idx] == 1
    nn = np.where(filled, np.nan_to_num(net, nan=0.0), 0.0)
    prec = float(alert_hit.mean())
    k = int(alert_hit.sum()); nn_ = len(alert_hit)
    wil = None
    if nn_:
        z = 1.96; ph = k / nn_
        den = 1 + z * z / nn_
        cen = ph + z * z / (2 * nn_)
        rad = z * ((ph * (1 - ph) / nn_ + z * z / (4 * nn_ * nn_)) ** 0.5)
        wil = [round((cen - rad) / den, 4), round((cen + rad) / den, 4)]
    import collections
    fr = collections.Counter([str(d["x_fill_reason"][i]) for i in idx])
    return dict(n_alerts=int(len(idx)), alerts_per_day=round(len(idx) / n_days, 2),
                fill_reasons=dict(fr.most_common(5)),
                ret30_median=round(float(np.median(d["ret_30"][idx])), 2),
                precision_ci=wil, net_per_alert_ci=L.boot_ci(nn[filled], reps=1000) if filled.sum() >= 5 else None,
                captured_all=int(captured.sum()), capture_all=round(float(captured.mean()), 4),
                captured_observable=int(captured[obs].sum()),
                capture_observable=round(float(captured[obs].mean()), 4) if obs.any() else None,
                precision=round(prec, 4), lift=round(prec / BASE_RATE_CUR, 2),
                n_filled=int(filled.sum()),
                net_per_alert=round(float(nn.mean()), 4),
                net_per_filled=round(float(nn[filled].mean()), 4) if filled.any() else None)


BASE_RATE_CUR = 0.01


if __name__ == "__main__":
    BASE_RATE_CUR = BASE_RATE[sys.argv[1]]
    main()
