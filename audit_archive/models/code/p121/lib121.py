#!/usr/bin/env python3
"""P121 공용 라이브러리 — US 1시간봉 신경망(MLP·HGB) 추가 발굴.

P120 규격을 그대로 쓰되, 이번 라운드에서 추가하는 것은 세 가지다.
 1) 횡단면 백분위를 '봉 단위(같은 ts)'로 계산한다(P120은 같은 날 단위). 브리프의 "봉 단위 횡단면" 준수.
 2) 청산 설계에 맞춘 라벨로 학습한 머리(head)를 추가한다 — 48h·TP5 / 72h·TP5 / 48h·TP10.
 3) 시장 급락(idx_r24) 조건부 결합을 개발 구간에서 탐색한다.
"""
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p120")
sys.path.insert(0, "<WORKSPACE>/research/.p119")
import lib120 as P  # noqa: E402
import lib119 as L19  # noqa: E402

BASE = "<WORKSPACE>/research/.p121/"
COST = P.COST["US"]
DESIGNS = P.DESIGNS["hourly"]          # (24,5),(48,5),(72,5),(72,10) — 24h는 플래토 참고용
DS_PAIRS = [(24, 0.05), (48, 0.05), (48, 0.10), (72, 0.05), (72, 0.10)]
DIP_THRESHOLDS = (-0.02, -0.03, -0.04)


def load():
    d = P.load_hourly("US")
    d["feats"] = list(d["feats"])
    return d


def base_mask(d):
    F = d["F"]
    return np.isfinite(F).sum(axis=1) >= int(0.6 * F.shape[1])


def rank_by(key, sc, valid, min_n=20):
    """key(ts 등)가 같은 행끼리 횡단면 백분위(0~1)."""
    out = np.full(len(sc), np.nan, np.float32)
    o = np.argsort(key, kind="stable")
    ks = key[o]
    bnd = np.r_[0, np.flatnonzero(np.diff(ks)) + 1, len(ks)]
    sub = np.asarray(sc)[o]
    vm = valid[o]
    for a, b in zip(bnd[:-1], bnd[1:]):
        v = sub[a:b][vm[a:b]]
        v = v[np.isfinite(v)]
        if len(v) < min_n:
            continue
        r = np.argsort(np.argsort(v, kind="stable"), kind="stable").astype(np.float32)
        tmp = np.full(b - a, np.nan, np.float32)
        idx = np.flatnonzero(vm[a:b])
        fin = np.isfinite(sub[a:b][vm[a:b]])
        tmp[idx[fin]] = r / max(len(v) - 1, 1)
        out[o[a:b]] = tmp
    return out


def prep():
    """로드 + 기본 마스크 + 체결필터 + 설계별 손익."""
    d = load()
    base = base_mask(d)
    v = P.hourly_volume("US")
    fill = P.fill_ok_hourly(d, v, base)
    nets = {}
    for (H, TP) in DS_PAIRS:
        pay, hit, ok, mfe, term = P.payoff("hourly", d, H, TP)
        nets[(H, TP)] = dict(pay=pay, hit=hit, ok=ok, mfe=mfe, term=term)
    return dict(d=d, base=base, fill=fill, nets=nets, cost=COST,
                day=(d["ts"] // 86400).astype(np.int32), ts=d["ts"])


def sample(ctx, mask, H, TP, extra_cost=0.0):
    """마스크 → 에피소드 중복 제거 → 정확 경로 재생 손익."""
    d = ctx["d"]
    idx = np.flatnonzero(mask)
    idx = P.episodes(idx, d["sym"], d["ts"], H)
    net, eks, ets = L19.exact(idx, d, H, int(round(TP * 100)), None, ctx["cost"] + extra_cost)
    ok = ~np.isnan(net)
    idx, net, ets = idx[ok], net[ok], ets[ok]
    return dict(net=net, day=(d["ts"][idx] // 86400), entry_ts=d["ts"][idx], exit_ts=ets, idx=idx)


def summary(ctx, r, key=None):
    s = P.summ(r["net"], r["day"])
    if s.get("n", 0) > 5:
        days = np.unique(np.r_[r["day"], r["exit_ts"] // 86400])
        liq = np.nan_to_num(ctx["d"]["F"][r["idx"], ctx["d"]["feats"].index("d_liq20")], nan=0.0)
        k = key if key is not None else liq
        s["portfolio"] = P.portfolio5(r["day"], r["exit_ts"] // 86400, r["net"], k, days=days)
        s["portfolio_liq"] = P.portfolio5(r["day"], r["exit_ts"] // 86400, r["net"], liq, days=days)
        s["quarterly"] = P.quarterly(r["net"], r["day"])
    return s


def gates(s, inv_pass):
    g = dict(G1=bool(s.get("n", 0) > 0 and s.get("mean", -1) > 0),
             G2=bool(s.get("n", 0) > 5 and s.get("ci_lo") is not None and s["ci_lo"] > 0),
             G3=bool(s.get("mean_ex_top5") is not None and s["mean_ex_top5"] > 0),
             G4=bool((s.get("portfolio") or {}).get("ret", -1) > 0),
             G5=bool(inv_pass))
    return g
