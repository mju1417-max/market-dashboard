#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_b_studies7.py — 제67차 P1: 90일 누적 데이터 7대 심층 연구.

1) 추천 성공 vs 실패의 사전 가격·거래대금·변동성 차이
2) 놓친 +5%/+10%/+20% 급등(미추천)의 선행 패턴
3) C1 고유사건의 점수 분위별 순수익 · 동시추천 버스트(1/2/3/4+) 효과
4) 가격상승 예측(+5% 도달) vs 실제 매매 순수익의 괴리 원인
5) 2h·6h·24h·72h 확률 보정(ECE·신뢰도 곡선·과신 구간)
6) 상승 후 급락 · 최대불리변동(MAE) 위험 분포
7) 과거시장 재현(VAL) vs 재사용 OOS vs 독립 미래 검증의 성능 차이

경계: 패널·원장은 읽기 전용, 신규 규칙은 **사전 고정 제안**만(승격 없음). 쓰기는 `.p67_track_b/`에만.
"""
from __future__ import annotations

import json
import sqlite3

import numpy as np

import p67_track_b_common as P
import p66_track_b_tracker as T

rng_glob = np.random.default_rng(67)


# ─────────────────────────────────────────────────────────────── 공용 통계
def auc(x, y):
    """y=1 집단이 x 에서 더 클 확률(Mann–Whitney)."""
    x = np.asarray(x, float)
    y = np.asarray(y, int)
    ok = np.isfinite(x)
    x, y = x[ok], y[ok]
    if y.sum() == 0 or (1 - y).sum() == 0:
        return None
    order = np.argsort(x, kind="stable")
    ranks = np.empty(x.size)
    ranks[order] = np.arange(1, x.size + 1)
    n1 = int(y.sum())
    n0 = x.size - n1
    return float((ranks[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0))


def cohend(a, b):
    a = np.asarray(a, float)
    b = np.asarray(b, float)
    a, b = a[np.isfinite(a)], b[np.isfinite(b)]
    if a.size < 5 or b.size < 5:
        return None
    sp = np.sqrt(((a.size - 1) * a.var(ddof=1) + (b.size - 1) * b.var(ddof=1)) / (a.size + b.size - 2))
    return float((a.mean() - b.mean()) / sp) if sp > 0 else None


def boot_day(values, days, n=2000, seed=67):
    """일 단위 클러스터 부트스트랩 95% 구간(사건 평균)."""
    values = np.asarray(values, float)
    days = np.asarray(days)
    ok = np.isfinite(values)
    values, days = values[ok], days[ok]
    if values.size < 3:
        return [None, None]
    uniq = np.unique(days)
    groups = [values[days == d] for d in uniq]
    rng = np.random.default_rng(seed)
    means = []
    for _ in range(n):
        pick = rng.integers(0, len(groups), len(groups))
        cat = np.concatenate([groups[i] for i in pick])
        means.append(cat.mean())
    return [P.r_(float(np.percentile(means, 2.5))), P.r_(float(np.percentile(means, 97.5)))]


def day_of(ts):
    return int(T.day_index(P.kst(int(ts))[:10].replace("-", "")))


def net(x, key, cost_mult=1.0):
    st = x[key]
    if st.get("ret_pct") is None:
        return None
    return float(st["ret_pct"]) - float(x["cost_bps"]) / 100.0 * cost_mult


STUDY_FEATS = ["ret5", "ret60", "ret360", "ret1440", "rng60", "rng1440", "ltv60", "ltv1440",
               "tvz24", "vol1440", "volacc", "rs_pct60", "disthi60", "disthi1440", "accel",
               "fill60", "logprice", "breadth5", "regime_z", "mkt_vol1440", "boxpos1440"]


def ev_rows(d, S):
    """사건 dict + 패널 사전특징 → 행렬형 레코드."""
    out = []
    for x in d:
        i = x["i"]
        f = {c: x["feats"].get(c) for c in STUDY_FEATS}
        out.append({"market": x["market"], "ts": x["ts"], "bin": x["bin"], "score": x["score"],
                    "p5": x["p_up5_72h"], "net24": net(x, "s24"), "net72": net(x, "s72"),
                    "mfe": x["mfe72_pct"], "mae": x["mae72_pct"], "r24": x["r24_pct"], "r72": x["r72_pct"],
                    "kind72": x["s72"].get("kind"), "feats": f, "day": day_of(x["ts"]),
                    "gidx": x["gidx"], "fill_status": x.get("fill_status")})
    return out


# ─────────────────────────────────────────────────────────────── 1) 성공 vs 실패 사전특징
def study1(rows):
    res = {"definition": "성공 = 24h 종가청산 비용차감 순수익 > 0 (OOS 사건단위, 지연체결 포함)",
           "n": len(rows), "n_success": sum(1 for x in rows if (x["net24"] or 0) > 0),
           "features": {}}
    y = np.array([1 if (x["net24"] or 0) > 0 else 0 for x in rows])
    for f in STUDY_FEATS:
        v = np.array([x["feats"].get(f) if x["feats"].get(f) is not None else np.nan for x in rows], float)
        a, b = v[y == 1], v[y == 0]
        res["features"][f] = {
            "n": int(np.isfinite(v).sum()),
            "win_median": P.r_(float(np.nanmedian(a)), 4) if np.isfinite(a).any() else None,
            "loss_median": P.r_(float(np.nanmedian(b)), 4) if np.isfinite(b).any() else None,
            "win_mean": P.r_(float(np.nanmean(a)), 4) if np.isfinite(a).any() else None,
            "loss_mean": P.r_(float(np.nanmean(b)), 4) if np.isfinite(b).any() else None,
            "cohen_d": P.r_(cohend(a, b), 3), "auc": P.r_(auc(v, y), 4)}
    ranking = sorted([(abs(v["cohen_d"] or 0), k, v) for k, v in res["features"].items()], reverse=True)
    res["top_by_abs_d"] = [{"feature": k, **v} for _, k, v in ranking[:6]]
    # 72h 기준도
    y72 = np.array([1 if (x["net72"] or 0) > 0 else 0 for x in rows])
    a72 = {}
    for f in STUDY_FEATS:
        v = np.array([x["feats"].get(f) if x["feats"].get(f) is not None else np.nan for x in rows], float)
        a72[f] = {"auc": P.r_(auc(v, y72), 4), "cohen_d": P.r_(cohend(v[y72 == 1], v[y72 == 0]), 3)}
    res["by_72h"] = a72
    return res


# ─────────────────────────────────────────────────────────────── 2) 놓친 급등
def build_universe(S, split="OOS"):
    m = S["split"] == split
    cols = {c: S[c][m] for c in ("market", "ts", "slot", "entry_px", "cost_base", "mfe_72h", "mae_72h",
                                "r_24h", "r_72h", "fill_ok", "p5_72h") + tuple(STUDY_FEATS)}
    return cols


def episodes_of(market, ts, mfe, thr, gap_bins=72):
    """같은 종목의 +thr% 도달 행을 360분(72빈) 간격으로 병합한 에피소드."""
    idx = np.where(np.isfinite(mfe) & (mfe >= thr))[0]
    if idx.size == 0:
        return []
    idx = idx[np.argsort(ts[idx], kind="stable")]
    eps = []
    cur = [idx[0]]
    for j in idx[1:]:
        if (ts[j] - ts[cur[-1]]) / 300 <= gap_bins:
            cur.append(j)
        else:
            eps.append(cur)
            cur = [j]
    eps.append(cur)
    return eps


def study2(ev_oos, uni, S):
    mks = np.unique(uni["market"])
    ev_by_mk = {}
    for x in ev_oos:
        ev_by_mk.setdefault(x["market"], []).append(x["ts"])
    ltv_all = np.asarray(uni["ltv60"], float)
    ltv_edges = np.quantile(ltv_all[np.isfinite(ltv_all)], np.linspace(0, 1, 11))
    mfe_all = uni["mfe_72h"] * 100
    nonsurge = np.isfinite(mfe_all) & (mfe_all < 5.0)
    r24 = np.asarray(uni["r_24h"], float)
    r72 = np.asarray(uni["r_72h"], float)
    mae = uni["mae_72h"] * 100
    cost = np.asarray(uni["cost_base"], float)
    ts_all = np.asarray(uni["ts"], np.int64)
    # 종목별 정렬 인덱스(대조군 탐색용)
    mk_sorted = {}
    for mk in mks:
        gi = np.where(uni["market"] == mk)[0]
        o = np.argsort(ts_all[gi], kind="stable")
        mk_sorted[mk] = (gi[o], ts_all[gi][o])
    rng = np.random.default_rng(67)
    out = {"definition": "에피소드 = 같은 종목 +5/10/20% 도달 행을 360분 간격으로 병합 · "
                         "포착 = 에피소드 구간(첫 도달행 −6h ~ +72h) 내 C1 NEW 추천 존재 · "
                         "대조군 = 같은 종목·같은 ltv60 10분위·±6시간 내 비급등 행(최대 30개) 층화 AUC",
           "thresholds": {}}
    for thr, key in ((5.0, "surge5"), (10.0, "surge10"), (20.0, "surge20")):
        n_eps = caught = 0
        missed = {"mfe": [], "net24": [], "net72": [], "mae": [], "day": []}
        caughtv = {"mfe": [], "net24": [], "net72": [], "day": []}
        feats_missed = {f: [] for f in STUDY_FEATS}
        feats_caught = {f: [] for f in STUDY_FEATS}
        strata = {f: {} for f in STUDY_FEATS}
        for mk in mks:
            gi, ts_s = mk_sorted[mk]
            if gi.size == 0:
                continue
            mfe_s = mfe_all[gi]
            for ep_rel in episodes_of(mk, ts_s, mfe_s, thr):
                n_eps += 1
                pos = ep_rel[0]
                g = int(gi[pos])
                t0 = int(ts_s[pos])
                hits = [t for t in ev_by_mk.get(mk, []) if t0 - 6 * 3600 <= t <= t0 + 72 * 3600]
                rec24 = (float(r24[g]) * 100 - float(cost[g]) / 100) if np.isfinite(r24[g]) else np.nan
                rec72 = (float(r72[g]) * 100 - float(cost[g]) / 100) if np.isfinite(r72[g]) else np.nan
                d = day_of(t0)
                tgt = caughtv if hits else missed
                if hits:
                    caught += 1
                tgt["mfe"].append(float(mfe_s[pos]))
                tgt["net24"].append(rec24)
                tgt["net72"].append(rec72)
                tgt["day"].append(d)
                if not hits:
                    tgt["mae"].append(float(mae[g]))
                    for f in STUDY_FEATS:
                        feats_missed[f].append(float(uni[f][g]) if np.isfinite(uni[f][g]) else np.nan)
                else:
                    for f in STUDY_FEATS:
                        feats_caught[f].append(float(uni[f][g]) if np.isfinite(uni[f][g]) else np.nan)
                # 대조군(같은 종목 ±6시간, 비급등) — 층화 키는 ltv60 분위
                lo = np.searchsorted(ts_s, t0 - 6 * 3600, "left")
                hi = np.searchsorted(ts_s, t0 + 6 * 3600, "right")
                cand = gi[lo:hi]
                cand = cand[nonsurge[cand]]
                if cand.size > 30:
                    cand = rng.choice(cand, 30, replace=False)
                lv = ltv_all[g]
                if not np.isfinite(lv) or cand.size == 0:
                    continue
                sk = int(np.clip(np.searchsorted(ltv_edges, lv, side="right") - 1, 0, 9))
                for f in STUDY_FEATS:
                    st = strata[f].setdefault(sk, [[], []])
                    vv = uni[f][g]
                    if np.isfinite(vv):
                        st[0].append(float(vv))
                    for c in cand:
                        vc = uni[f][c]
                        if np.isfinite(vc):
                            st[1].append(float(vc))
        feats = {}
        for f in STUDY_FEATS:
            a = np.array(feats_missed[f], float)
            b = np.array(feats_caught[f], float)
            num = den = 0.0
            for sk, (x1, x0) in strata[f].items():
                if len(x1) < 3 or len(x0) < 3:
                    continue
                aa = auc(np.concatenate([np.array(x1), np.array(x0)]),
                         np.r_[np.ones(len(x1)), np.zeros(len(x0))])
                if aa is not None:
                    num += aa * len(x1)
                    den += len(x1)
            feats[f] = {"missed_median": P.r_(float(np.nanmedian(a)), 4) if np.isfinite(a).any() else None,
                        "caught_median": P.r_(float(np.nanmedian(b)), 4) if np.isfinite(b).any() else None,
                        "auc_caught_higher": P.r_(auc(np.concatenate([a, b]),
                                                      np.r_[np.zeros(a.size), np.ones(b.size)]), 4)
                        if a.size > 5 and b.size > 5 else None,
                        "auc_surge_vs_control_stratified": P.r_(num / den, 4) if den else None}
        top = sorted([(abs((v["auc_surge_vs_control_stratified"] or 0.5) - 0.5), k, v)
                      for k, v in feats.items()], reverse=True)[:5]
        out["thresholds"][key] = {
            "n_episodes": n_eps, "caught": caught, "missed": n_eps - caught,
            "capture_rate": P.r_(caught / max(n_eps, 1)),
            "missed_net24_mean_pct": P.r_(float(np.nanmean(missed["net24"]))) if missed["net24"] else None,
            "missed_net24_ci95": boot_day(missed["net24"], missed["day"]),
            "missed_net72_mean_pct": P.r_(float(np.nanmean(missed["net72"]))) if missed["net72"] else None,
            "missed_net72_ci95": boot_day(missed["net72"], missed["day"]),
            "caught_net24_mean_pct": P.r_(float(np.nanmean(caughtv["net24"]))) if caughtv["net24"] else None,
            "caught_net72_mean_pct": P.r_(float(np.nanmean(caughtv["net72"]))) if caughtv["net72"] else None,
            "missed_mae_median_pct": P.r_(float(np.nanmedian(missed["mae"]))) if missed["mae"] else None,
            "features_missed_vs_caught": feats,
            "top_presurge_features": [{"feature": k, **v} for _, k, v in top],
            "caveat": "미포착 에피소드의 수익은 ‘에피소드 시작 행에서 샀다면’의 사후 상한 — 실현 규칙이 아니다",
        }
    mf = uni["mfe_72h"] * 100
    ev_keys = {(x["market"], x["ts"]) for x in ev_oos}
    rec_mask = np.array([(m, int(t)) in ev_keys for m, t in zip(uni["market"], uni["ts"])])
    out["row_level_reference"] = {
        f"+{int(thr)}%": {"rows": int(np.nansum(mf >= thr)),
                          "recommended_share": P.r_(float(np.mean(rec_mask[np.isfinite(mf) & (mf >= thr)])), 4)}
        for thr in (5.0, 10.0, 20.0)}
    return out


# ─────────────────────────────────────────────────────────────── 3) 점수 분위 · 버스트
def study3(rows):
    out = {}
    for key in ("net24", "net72"):
        v = np.array([x[key] if x[key] is not None else np.nan for x in rows], float)
        sc = np.array([x["score"] for x in rows], float)
        days = np.array([x["day"] for x in rows])
        ok = np.isfinite(v)
        qs = np.quantile(sc[ok], [0.25, 0.5, 0.75])
        q = {}
        for i in range(4):
            m = ok & (sc >= (qs[i - 1] if i > 0 else -9)) & (sc < (qs[i] if i < 3 else 9))
            q[f"Q{i+1}"] = {"n": int(m.sum()), "net_mean_pct": P.r_(float(v[m].mean())) if m.any() else None,
                            "ci95": boot_day(v[m], days[m]),
                            "win_rate": P.r_(float((v[m] > 0).mean())) if m.any() else None}
        # 버스트(같은 결정 빈 동시 추천 수)
        from collections import Counter
        cnt = Counter((x["bin"]) for x in rows)
        size = np.array([cnt[x["bin"]] if x["bin"] in cnt else 0 for x in rows])
        burst = {}
        for k, mask in (("1", size == 1), ("2", size == 2), ("3", size == 3), ("4+", size >= 4)):
            m = ok & mask
            burst[k] = {"n": int(m.sum()),
                        "net_mean_pct": P.r_(float(v[m].mean())) if m.any() else None,
                        "ci95": boot_day(v[m], days[m]),
                        "win_rate": P.r_(float((v[m] > 0).mean())) if m.any() else None,
                        "share": P.r_(float(m.sum() / max(ok.sum(), 1)))}
        out[key] = {"quartiles": q, "score_return_corr": P.r_(float(np.corrcoef(sc[ok], v[ok])[0, 1]), 4)
                    if ok.sum() > 10 else None, "burst": burst}
    return out


# ─────────────────────────────────────────────────────────────── 4) 가격예측 vs 매매수익 괴리
def study4(rows):
    p5 = np.array([x["p5"] if x["p5"] is not None else np.nan for x in rows], float)
    mfe = np.array([x["mfe"] if x["mfe"] is not None else np.nan for x in rows], float)
    net24 = np.array([x["net24"] if x["net24"] is not None else np.nan for x in rows], float)
    net72 = np.array([x["net72"] if x["net72"] is not None else np.nan for x in rows], float)
    r24 = np.array([x["r24"] if x["r24"] is not None else np.nan for x in rows], float)
    kind = np.array([x["kind72"] for x in rows])
    ok = np.isfinite(p5)
    qs = np.quantile(p5[ok], [0.2, 0.4, 0.6, 0.8])
    tab = {}
    for i in range(5):
        m = ok & (p5 >= (qs[i - 1] if i > 0 else -9)) & (p5 < (qs[i] if i < 4 else 9))
        hit = m & np.isfinite(mfe) & (mfe >= 5)
        tab[f"Q{i+1}"] = {
            "n": int(m.sum()), "p5_mean": P.r_(float(p5[m].mean()), 4),
            "hit5_rate": P.r_(float((mfe[m] >= 5).mean()), 4),
            "tp_first_rate": P.r_(float((kind[m] == "TP").mean()), 4),
            "net24_mean_pct": P.r_(float(np.nanmean(net24[m]))) if m.any() else None,
            "net72_mean_pct": P.r_(float(np.nanmean(net72[m]))) if m.any() else None,
            "hit5_but_net24_negative_share": P.r_(float((net24[hit] < 0).mean()), 4) if hit.any() else None,
            "hit5_r24_mean_pct": P.r_(float(np.nanmean(r24[hit] - 0.0))) if hit.any() else None,
            "hit5_mae_median_pct": P.r_(float(np.nanmedian(
                np.array([x["mae"] if x["mae"] is not None else np.nan for x in rows])[hit])), 4) if hit.any() else None,
        }
    # 괴리 분해
    hit = np.isfinite(mfe) & (mfe >= 5)
    res = {
        "buckets_by_p5": tab,
        "corr_p5_net24": P.r_(float(np.corrcoef(p5[ok & np.isfinite(net24)], net24[ok & np.isfinite(net24)])[0, 1]), 4),
        "corr_p5_hit5": P.r_(float(np.corrcoef(p5[ok & np.isfinite(mfe)], (mfe[ok & np.isfinite(mfe)] >= 5).astype(float))[0, 1]), 4),
        "decomposition": {
            "n_hit5": int(hit.sum()),
            "share_hit5_but_net24_negative": P.r_(float((net24[hit] < 0).mean()), 4),
            "hit5_r24_mean_pct": P.r_(float(np.nanmean(r24[hit]))),
            "hit5_net24_mean_pct": P.r_(float(np.nanmean(net24[hit]))),
            "hit5_net72_mean_pct": P.r_(float(np.nanmean(net72[hit]))),
            "tp_first_net72_mean_pct": P.r_(float(np.nanmean(net72[kind == "TP"]))),
            "sl_first_share": P.r_(float((kind == "SL").mean()), 4),
            "time_share": P.r_(float((np.char.startswith(kind.astype(str), "TIME")).mean()), 4),
            "note": "+5% 도달(hit5)은 '한 번이라도 +5%를 찍었는가'이고 매매는 '찍은 뒤 어디서 청산했는가'다. "
                    "고p5 구간에서도 24h 종가청산 순수익이 음수인 비중을 따로 센다.",
        },
        "fade": {
            "n_hit10": int((mfe >= 10).sum()),
            "hit10_but_r24_negative_share": P.r_(float((r24[mfe >= 10] < 0).mean()), 4) if (mfe >= 10).any() else None,
            "hit10_r24_mean_pct": P.r_(float(np.nanmean(r24[mfe >= 10]))) if (mfe >= 10).any() else None,
        },
    }
    return res


# ─────────────────────────────────────────────────────────────── 5) 확률 보정
def ece_table(pred, obs, k=10):
    qs = np.quantile(pred, np.linspace(0, 1, k + 1)[1:-1])
    edges = np.unique(np.concatenate([[pred.min()], qs, [pred.max()]]))
    bins = []
    for i in range(len(edges) - 1):
        m = (pred >= edges[i]) & ((pred <= edges[i + 1]) if i == len(edges) - 2 else (pred < edges[i + 1]))
        if m.sum() == 0:
            continue
        bins.append({"n": int(m.sum()), "pred": P.r_(float(pred[m].mean()), 4),
                     "obs": P.r_(float(obs[m].mean()), 4),
                     "share": P.r_(float(m.sum() / pred.size), 4),
                     "overconfident": bool(pred[m].mean() > obs[m].mean())})
    ece = float(sum(abs(b["pred"] - b["obs"]) * b["share"] for b in bins))
    # 기대 보정 오차(과신 구간 가중)
    over = [b for b in bins if b["pred"] > b["obs"]]
    return {"n_bins": len(bins), "bins": bins, "ece_sum": P.r_(ece),
            "brier": P.r_(float(np.mean((pred - obs) ** 2)), 6),
            "overconfident_bins": len(over),
            "overconfident_share": P.r_(float(sum(b["share"] for b in over)), 4),
            "mean_overconfidence_pp": P.r_(float(np.mean([(b["pred"] - b["obs"]) * 100 for b in over])), 3)
            if over else None}


def study5(ev, S):
    out = {"c1_p5_72h": {}, "population_4horizons": {}, "population_other_targets": {}}
    for sp in P.SPLITS:
        rows = [x for x in ev[sp] if x["p_up5_72h"] is not None and x["mfe72_pct"] is not None]
        if len(rows) < 30:
            continue
        p = np.array([x["p_up5_72h"] for x in rows], float)
        o = (np.array([x["mfe72_pct"] for x in rows], float) >= 5).astype(float)
        out["c1_p5_72h"][sp] = {"n": len(rows), "base_rate": P.r_(float(o.mean()), 4),
                                "pred_mean": P.r_(float(p.mean()), 4), **ece_table(p, o, 5),
                                "ece5": T.r_(float(np.sum([abs(b["pred"] - b["obs"]) * b["share"]
                                                           for b in ece_table(p, o, 5)["bins"]])), 4)}
    db = P.ROOT / ".p65_track_a" / "recommendation_ledger.db"
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    for hz, key in ((120, "2h"), (360, "6h"), (1440, "24h"), (4320, "72h")):
        rows = con.execute("""SELECT p.p_up5, o.actual_hit5 FROM outcomes o
                              JOIN predictions p ON p.pred_id=o.pred_id
                              WHERE o.horizon_min=? AND o.eval_status LIKE 'CONFIRMED%'
                                AND p.p_up5 IS NOT NULL AND o.actual_hit5 IS NOT NULL""", (hz,)).fetchall()
        if len(rows) < 100:
            continue
        p = np.array([r[0] for r in rows], float)
        o = np.array([r[1] for r in rows], float)
        t5 = ece_table(p, o, 10)
        out["population_4horizons"][key] = {"n": len(rows), "base_rate": P.r_(float(o.mean()), 4), **t5}
        for th, pc, ac in (("10", "p_up10", "actual_hit10"), ("20", "p_up20", "actual_hit20")):
            rr = con.execute(f"""SELECT p.{pc}, o.{ac} FROM outcomes o JOIN predictions p ON p.pred_id=o.pred_id
                                 WHERE o.horizon_min=? AND o.eval_status LIKE 'CONFIRMED%'
                                   AND p.{pc} IS NOT NULL AND o.{ac} IS NOT NULL""", (hz,)).fetchall()
            if len(rr) < 100:
                continue
            pp = np.array([r[0] for r in rr], float)
            oo = np.array([r[1] for r in rr], float)
            tt = ece_table(pp, oo, 10)
            out["population_other_targets"][f"{key}_+{th}%"] = {
                "n": len(rr), "base_rate": P.r_(float(oo.mean()), 4), "ece_sum": tt["ece_sum"],
                "overconfident_share": tt["overconfident_share"],
                "mean_overconfidence_pp": tt["mean_overconfidence_pp"],
                "worst_bin": max(tt["bins"], key=lambda b: abs(b["pred"] - b["obs"]))}
    con.close()
    # 66차 5분위 값과 대조
    e66 = P.jload(P.P66 / "ece_calibration.json", {}) or {}
    out["cross_check_p66_5bin"] = {k: {"p66_5bin_sum": v.get("p66_ece_sum"),
                                       "this_10bin_sum": out["population_4horizons"].get(k, {}).get("ece_sum")}
                                   for k, v in (e66.get("gpt_compare", {}) or {}).items()}
    return out


# ─────────────────────────────────────────────────────────────── 6) MAE 위험
def study6(rows_splits):
    out = {}
    for sp, rows in rows_splits.items():
        mae = np.array([x["mae"] if x["mae"] is not None else np.nan for x in rows], float)
        mfe = np.array([x["mfe"] if x["mfe"] is not None else np.nan for x in rows], float)
        r24 = np.array([x["r24"] if x["r24"] is not None else np.nan for x in rows], float)
        r72 = np.array([x["r72"] if x["r72"] is not None else np.nan for x in rows], float)
        kind = np.array([x["kind72"] for x in rows])
        ok = np.isfinite(mae)
        q = {p: P.r_(float(np.nanpercentile(mae, p))) for p in (5, 10, 25, 50, 75, 90, 95)}
        cvar = float(np.nanmean(np.sort(mae[ok])[:max(1, int(0.05 * ok.sum()))]))
        hit5 = np.isfinite(mfe) & (mfe >= 5)
        hit10 = np.isfinite(mfe) & (mfe >= 10)
        out[sp] = {
            "n": int(ok.sum()),
            "mae_quantiles_pct": q, "mae_cvar5_pct": P.r_(cvar),
            "mae_le_minus5_share": P.r_(float((mae <= -5).mean()), 4),
            "mae_le_minus10_share": P.r_(float((mae <= -10).mean()), 4),
            "mfe_quantiles_pct": {p: P.r_(float(np.nanpercentile(mfe, p))) for p in (25, 50, 75, 90, 95)},
            "hit5": {"n": int(hit5.sum()), "mae_median_pct": P.r_(float(np.nanmedian(mae[hit5]))),
                     "r24_negative_share": P.r_(float((r24[hit5] < 0).mean()), 4),
                     "r24_mean_pct": P.r_(float(np.nanmean(r24[hit5]))),
                     "r72_negative_share": P.r_(float((r72[hit5] < 0).mean()), 4),
                     "r72_mean_pct": P.r_(float(np.nanmean(r72[hit5])))},
            "hit10": {"n": int(hit10.sum()), "mae_median_pct": P.r_(float(np.nanmedian(mae[hit10]))),
                      "r72_negative_share": P.r_(float((r72[hit10] < 0).mean()), 4),
                      "r72_mean_pct": P.r_(float(np.nanmean(r72[hit10])))},
            "tp_first": {"n": int((kind == "TP").sum()),
                         "r72_mean_pct": P.r_(float(np.nanmean(r72[kind == "TP"]))),
                         "mae_median_pct": P.r_(float(np.nanmedian(mae[kind == "TP"])))},
            "worst5_examples": [
                {"market": rows[i]["market"], "kst": P.kst(rows[i]["ts"]),
                 "mae_pct": rows[i]["mae"], "mfe_pct": rows[i]["mfe"], "r24_pct": rows[i]["r24"]}
                for i in np.argsort(mae)[:5] if np.isfinite(mae[i])],
        }
    return out


# ─────────────────────────────────────────────────────────────── 7) 재현 vs 미래
def study7(ev, S):
    out = {"splits": {}, "independent_future": {}}
    for sp in P.SPLITS:
        rows = [x for x in ev[sp] if x["fill_ok"]]
        if not rows:
            continue
        n24 = [net(x, "s24") for x in rows]
        n72 = [net(x, "s72") for x in rows]
        d = [day_of(x["ts"]) for x in rows]
        v24 = np.array([v if v is not None else np.nan for v in n24], float)
        v72 = np.array([v if v is not None else np.nan for v in n72], float)
        out["splits"][sp] = {
            "label": P.SPLIT_LABEL[sp], "n_events": len(rows),
            "n_filled": len([x for x in rows if x["fill_ok"]]),
            "net24_mean_pct": P.r_(float(np.nanmean(v24))), "net24_ci95": boot_day(v24, d),
            "net24_win_rate": P.r_(float(np.nanmean(v24 > 0)), 4),
            "net72_mean_pct": P.r_(float(np.nanmean(v72))), "net72_ci95": boot_day(v72, d),
            "hit5_rate": P.r_(float(np.nanmean(np.array([x["mfe72_pct"] for x in rows], float) >= 5)), 4),
            "mae_median_pct": P.r_(float(np.nanmedian([x["mae72_pct"] for x in rows]))),
            "p5_mean": P.r_(float(np.nanmean([x["p_up5_72h"] for x in rows if x["p_up5_72h"] is not None]))),
        }
    bars_last = None
    try:
        import polars as pl
        df = pl.read_parquet(str(P.DATA / "bars" / "batch_11.parquet"), columns=["ts"])
        bars_last = int(df["ts"].max())
    except Exception:
        pass
    out["independent_future"] = {
        "data_end_kst": P.kst(bars_last) if bars_last else "2026-11-21T24:00+09:00",
        "requested_start": "2026-11-22",
        "independent_days_available": 0,
        "note": "90일 패널 종료(2026-11-21) 이후 봉이 없어 독립 미래 표본은 0일. "
                "OOS(10-24~11-05)는 65·66차에서 반복 사용한 재사용 표본, RETRO(11-09~11-21)는 개발에 사용된 구간.",
        "dev_in_sample": "DEV 예측(p5_72h)은 누수 방지를 위해 패널에 NaN 으로 비워져 있어 C1 재현 불가 — "
                         "in-sample 수치는 p65 학습 보고(train 312,000행)로만 존재",
    }
    # 재사용 감쇠
    a = out["splits"]
    if "VAL" in a and "OOS" in a and "RETRO" in a:
        out["decay"] = {
            "VAL_to_OOS_net24_pp": P.r_((a["OOS"]["net24_mean_pct"] or 0) - (a["VAL"]["net24_mean_pct"] or 0)),
            "OOS_to_RETRO_net24_pp": P.r_((a["RETRO"]["net24_mean_pct"] or 0) - (a["OOS"]["net24_mean_pct"] or 0)),
            "VAL_to_OOS_net72_pp": P.r_((a["OOS"]["net72_mean_pct"] or 0) - (a["VAL"]["net72_mean_pct"] or 0)),
            "OOS_to_RETRO_net72_pp": P.r_((a["RETRO"]["net72_mean_pct"] or 0) - (a["OOS"]["net72_mean_pct"] or 0)),
        }
    return out


def main():
    ev = P.jload(P.OUT67 / "events_all.json")
    if ev is None:
        raise SystemExit("먼저 research/p67_track_b_events.py")
    S = P.load_panel(feats=True)
    rows_oos = ev_rows(ev["OOS"], S)
    uni = build_universe(S, "OOS")
    out = {
        "built_kst": P.now_kst(),
        "scope": {"OOS_events": len(rows_oos), "OOS_universe_rows": int(uni["market"].size),
                  "policy": "사건=고유 NEW · 진입=지연체결 포함 · 비용=종목별 base bps · 신규 규칙은 제안만"},
        "study1_success_vs_failure": study1(rows_oos),
        "study2_missed_surges": study2(ev["OOS"], uni, S),
        "study3_score_burst": study3(rows_oos),
        "study4_price_vs_trade": study4(rows_oos),
        "study5_calibration": study5(ev, S),
        "study6_mae_risk": study6({"OOS": rows_oos, "RETRO": ev_rows(ev["RETRO"], S)}),
        "study7_reproduction_vs_future": study7(ev, S),
    }
    P.jsave(P.OUT67 / "studies7.json", out)
    print(json.dumps({"stage": "studies7",
                      "s1_top": [x["feature"] for x in out["study1_success_vs_failure"]["top_by_abs_d"][:3]],
                      "s2": {k: {"eps": v["n_episodes"], "capture": v["capture_rate"],
                                 "missed_net24": v["missed_net24_mean_pct"]}
                             for k, v in out["study2_missed_surges"]["thresholds"].items()},
                      "s3": {k: {"Q1": v["quartiles"]["Q1"]["net_mean_pct"], "Q4": v["quartiles"]["Q4"]["net_mean_pct"],
                                 "burst": {b: v["burst"][b]["net_mean_pct"] for b in v["burst"]}}
                             for k, v in out["study3_score_burst"].items()},
                      "s4": out["study4_price_vs_trade"]["decomposition"],
                      "s5_c1": {k: v["ece_sum"] for k, v in out["study5_calibration"]["c1_p5_72h"].items()},
                      "s5_pop": {k: v["ece_sum"] for k, v in out["study5_calibration"]["population_4horizons"].items()},
                      "s6": {k: {"mae50": v["mae_quantiles_pct"][50], "cvar5": v["mae_cvar5_pct"]}
                             for k, v in out["study6_mae_risk"].items()},
                      "s7": {k: v["net24_mean_pct"] for k, v in out["study7_reproduction_vs_future"]["splits"].items()}},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
