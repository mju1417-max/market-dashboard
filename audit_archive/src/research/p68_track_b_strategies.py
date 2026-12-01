#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p68_track_b_strategies.py — 제68차 트랙B P1-C: 수익형 전략 연구 방향 수정 A~G (지시서 Ⅵ).

데이터: p65 트랙B 90일 패널·예측·C1 사건(`.p67_track_b/events_all.json`, 읽기 전용)
원칙
  · C1(`p5_72h` ≥ 0.861486, 360분 쿨다운)은 **비교 기준선**이며 승격하지 않는다.
  · 모든 신규 규칙은 **사전 고정**(p67 §3.2 제안 그대로)하고 OOS·RETRO를 분리 보고한다.
  · 동일 시간순 포트폴리오 규칙(자본 100·슬롯·중복금지·비용·5분 MTM·MDD·일별 CI)을 모든 전략에 적용.
  · 기존 OOS로 재최적화하지 않는다(문턱·규칙 고정).

산출: research/.p68_track_b/strategies_ag.json
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p68_track_b_common as C   # noqa: E402
import p67_track_b_common as P   # noqa: E402
import p66_track_b_tracker as T  # noqa: E402

OUT = C.OUT68
CUT = 0.861486
COOLDOWN = 360


EFEATS = ["ret5", "ret15", "ret30", "ret60", "ret120", "ret1440", "rng15", "rng60", "ltv60",
          "ltv1440", "tvz24", "accel", "fill60", "disthi1440", "boxpos1440", "ma1440", "vol1440",
          "mkt_ret60", "mkt_ret1440", "mkt_vol1440", "breadth5", "regime_z", "rs_pct60",
          "excess60", "logprice", "hour_sin", "hour_cos"]


def load_panel_feats():
    cols = list(T.panel_cols()) + ["mfe_24h", "mae_24h"] + [c for c in EFEATS if c not in T.panel_cols()]
    S = T.load_panel(splits=("DEV", "VAL", "OOS", "RETRO"), cols=cols)
    t5 = np.asarray(S["t5"], float)
    t10 = np.asarray(S["t10"], float)
    t20 = np.asarray(S["t20"], float)
    for nm, t in (("hit5", t5), ("hit10", t10), ("hit20", t20)):
        for hz, w in (("24h", 288), ("72h", 864)):
            S[f"{nm}_{hz}"] = ((t >= 0) & (t <= w)).astype(np.int8)
    return S


def events():
    d = C.jload(C.P67OUT / "events_all.json") or {}
    return d


def split_mask(S, sp):
    return S["split"] == sp


def day_key(ts):
    return np.array([int(t) // 86400 for t in ts])


def stats(v, days=None, cluster=True):
    v = np.asarray(v, float)
    ok = np.isfinite(v)
    if not ok.any():
        return {"n": 0}
    vv = v[ok]
    return {"n": int(vv.size), "mean": C.r_(float(vv.mean())), "median": C.r_(float(np.median(vv))),
            "win": C.r_(float((vv > 0).mean())),
            "ci95": C.boot_mean(vv, np.asarray(days)[ok] if days is not None else None,
                                n=2000, cluster=cluster and days is not None)}


def net_of(S, idx, hz="24h", cost_mult=1.0):
    """비용 차감 순수익%(기본: 종목별 base bps)."""
    r = np.asarray(S[f"r_{hz}"])[idx]
    cost = np.asarray(S["cost_base"])[idx] / 100.0 * cost_mult
    return r * 100.0 - cost


def ev_list(S, idx, split, cost_mult=1.0, size_mult=None):
    out = []
    for j, i in enumerate(idx):
        e = C.build_event(S, int(i), split)
        if e["entry_px"] is None or not np.isfinite(e["entry_px"]):
            continue
        if size_mult is not None:
            e["size_mult"] = float(size_mult[j])
        out.append(e)
    return out


def run_port(S, C5, idx, split, slots=20, strategy="24h_close", cost_mult=1.0):
    ev = ev_list(S, idx, split, cost_mult=cost_mult)
    if not ev:
        return None
    r = P.simulate_5m(ev, C5, None, strategy, slots, capital=100.0, cost_mult=cost_mult,
                      include_pending_orders=True)
    keep = {k: r[k] for k in ("n_orders", "n_taken", "total_net_pct", "mdd_mtm_pct", "mdd_realized_pct",
                              "boot_ci95_daily", "trade_net_mean_pct", "trade_win_rate", "n_unresolved",
                              "n_skipped_slot", "fill_rate_of_orders", "n_days")}
    return keep


def main():
    S = load_panel_feats()
    E = events()
    C5, mks = P.load_close5()
    res = {"generated_at": C.now_kst(),
           "baseline": "C1_p5_72h (p5_72h>=0.861486, 360분 쿨다운) — 승격 아님",
           "bounds": "패널·예측·사건 읽기 전용 · 신규 규칙 사전 고정 · 자동주문 0",
           "studies": {}}

    # ── 기준선: C1 (사건 기반)
    base = {}
    for sp in ("OOS", "RETRO"):
        ev = E.get(sp) or []
        b = {"n_events": len(ev), "n_positions": len(ev)}
        nets24 = np.array([(x["s24"]["ret_pct"] if x["s24"]["ret_pct"] is not None else np.nan) for x in ev])
        nets24 = nets24 - np.array([x["cost_bps"] / 100.0 for x in ev])
        b["net24"] = stats(nets24, [int(x["ts"]) // 86400 for x in ev])
        nets72 = np.array([(x["s72"]["ret_pct"] if x["s72"]["ret_pct"] is not None else np.nan) for x in ev])
        nets72 = nets72 - np.array([x["cost_bps"] / 100.0 for x in ev])
        b["net72"] = stats(nets72, [int(x["ts"]) // 86400 for x in ev])
        b["ports"] = {}
        for strat in ("24h_close", "72h_tp10sl5"):
            for slots in (20, 100):
                idx = np.array([x["i"] for x in ev if x["s24"]["ret_pct"] is not None
                                if (strat == "24h_close") or x["s72"]["ret_pct"] is not None], dtype=np.int64)
                if idx.size == 0:
                    continue
                idx = np.array([x["i"] for x in ev], dtype=np.int64)
                b["ports"][f"{strat}_{slots}"] = run_port(S, C5, idx, sp, slots=slots, strategy=strat)
        base[sp] = b
    res["baseline_c1"] = base

    # ══════════════════════════════════════════════════ A. 조용한 구간(사전 고정 규칙)
    A = {"rule": "ret60<=-0.5% & vol1440<=분위40% & fill60>=0.5 & tvz24>=1 (p67 사전 고정 그대로)",
         "note": "사후 상승 시작점을 쓰지 않고, 그 시점 특징으로 조건을 만족한 모든 행을 평가",
         "splits": {}}
    for sp in ("OOS", "RETRO"):
        m = split_mask(S, sp)
        v1440 = np.asarray(S["vol1440"], float)
        q40 = np.nanquantile(v1440[m], 0.40)
        sel = (m & (np.asarray(S["ret60"]) <= -0.005) & (v1440 <= q40)
               & (np.asarray(S["fill60"]) >= 0.5) & (np.asarray(S["tvz24"]) >= 1)
               & np.isfinite(np.asarray(S["r_24h"])))
        idx = np.where(sel)[0]
        base_idx = np.where(m & np.isfinite(np.asarray(S["r_24h"])))[0]
        d = {"n_selected": int(idx.size), "share_of_split": C.r_(idx.size / max(base_idx.size, 1), 4)}
        if idx.size:
            d["hit5_24h"] = C.r_(float(np.nanmean(np.asarray(S["hit5_24h"])[idx]))) if "hit5_24h" in S else None
            d["base_hit5_24h"] = C.r_(float(np.nanmean(np.asarray(S["hit5_24h"])[base_idx])))
            d["hit10_24h"] = C.r_(float(np.nanmean(np.asarray(S["hit10_24h"])[idx])))
            d["hit20_24h"] = C.r_(float(np.nanmean(np.asarray(S["hit20_24h"])[idx])))
            d["net24"] = stats(net_of(S, idx, "24h"), day_key(np.asarray(S["ts"])[idx]))
            d["net72"] = stats(net_of(S, idx, "72h"), day_key(np.asarray(S["ts"])[idx]))
            d["base_net24"] = stats(net_of(S, base_idx, "24h"), day_key(np.asarray(S["ts"])[base_idx]))
            d["ports"] = {f"24h_close_{sl}": run_port(S, C5, idx, sp, slots=sl) for sl in (20, 100)}
            d["ports"]["72h_tp10sl5_20"] = run_port(S, C5, idx, sp, slots=20, strategy="72h_tp10sl5")
        A["splits"][sp] = d
    res["studies"]["A_quiet"] = A

    # ══════════════════════════════════════════════════ B. 시장 국면
    B = {"definition": "C1 사건의 regime_z·mkt_vol1440·breadth5 5분위(각 split 내)별 24h 순수익",
         "splits": {}}
    for sp in ("OOS", "RETRO"):
        ev = E.get(sp) or []
        ii = np.array([x["i"] for x in ev], dtype=np.int64)
        out = {}
        for f in ("regime_z", "mkt_vol1440", "breadth5"):
            v = np.asarray(S[f], float)[ii]
            if not np.isfinite(v).any():
                continue
            qs = np.nanquantile(v, [0, 0.2, 0.4, 0.6, 0.8, 1.0])
            rows = []
            for k in range(5):
                mm = (v >= qs[k]) & (v <= qs[k + 1] if k == 4 else v < qs[k + 1])
                if mm.sum() < 5:
                    continue
                rows.append({"q": k + 1, "range": [C.r_(float(qs[k])), C.r_(float(qs[k + 1]))],
                             "n": int(mm.sum()),
                             "net24": stats(net_of(S, ii[mm], "24h"), day_key(np.asarray(S["ts"])[ii[mm]]))})
            out[f] = rows
        # 사전 고정 필터: regime_z 상위 40%
        v = np.asarray(S["regime_z"], float)[ii]
        top = v >= np.nanquantile(v, 0.6)
        out["filter_regime_top40"] = {
            "n": int(top.sum()),
            "net24": stats(net_of(S, ii[top], "24h"), day_key(np.asarray(S["ts"])[ii[top]])),
            "ports_24h_20": run_port(S, C5, ii[top], sp, slots=20),
            "others_net24": stats(net_of(S, ii[~top], "24h"), day_key(np.asarray(S["ts"])[ii[~top]])),
        }
        B["splits"][sp] = out
    res["studies"]["B_regime"] = B

    # ══════════════════════════════════════════════════ C. 동시추천 버스트
    Cst = {"definition": "같은 결정시각(ts) C1 NEW 사건 수 = 버스트 크기. 4+ vs 1~3",
           "splits": {}}
    for sp in ("OOS", "RETRO"):
        ev = E.get(sp) or []
        cnt = {}
        for x in ev:
            cnt[x["ts"]] = cnt.get(x["ts"], 0) + 1
        big = np.array([cnt[x["ts"]] >= 4 for x in ev])
        ii = np.array([x["i"] for x in ev], dtype=np.int64)
        d = {"n_events": len(ev), "n_big": int(big.sum()),
             "big": stats(net_of(S, ii[big], "24h"), day_key(np.asarray(S["ts"])[ii[big]])),
             "small": stats(net_of(S, ii[~big], "24h"), day_key(np.asarray(S["ts"])[ii[~big]])),
             "big72": stats(net_of(S, ii[big], "72h"), day_key(np.asarray(S["ts"])[ii[big]])),
             "small72": stats(net_of(S, ii[~big], "72h"), day_key(np.asarray(S["ts"])[ii[~big]]))}
        if sp == "OOS":
            tss = np.array([x["ts"] for x in ev])
            half = tss <= np.median(tss)
            d["oos_half1"] = {"big": stats(net_of(S, ii[big & half], "24h")),
                              "small": stats(net_of(S, ii[~big & half], "24h"))}
            d["oos_half2"] = {"big": stats(net_of(S, ii[big & ~half], "24h")),
                              "small": stats(net_of(S, ii[~big & ~half], "24h"))}
        # 사전 고정 배분 규칙: 버스트 4+ 만 진입(단독·소버스트 제외), 24h 청산
        d["ports_big_only_20"] = run_port(S, C5, ii[big], sp, slots=20)
        d["ports_all_20"] = run_port(S, C5, ii, sp, slots=20)
        Cst["splits"][sp] = d
    res["studies"]["C_burst"] = Cst

    # ══════════════════════════════════════════════════ D. 유동성·체결
    D = {"rule": "5분 거래대금 = 10^ltv60 / 12 로 추정, 100만원 참여율 = 1e6/tv5, "
                 "5분 참여 상한 10% → 부분체결, 충격 = 30bp×sqrt(참여율)",
         "splits": {}}
    for sp in ("OOS", "RETRO"):
        ev = E.get(sp) or []
        ii = np.array([x["i"] for x in ev], dtype=np.int64)
        ltv = np.asarray(S["ltv60"], float)[ii]
        tv60 = np.maximum(10 ** ltv - 1, 1.0)
        tv5 = tv60 / 12.0
        part = 1e6 / np.maximum(tv5, 1.0)
        fill = np.minimum(1.0, 0.10 / np.maximum(part, 1e-9))
        impact_bps = 30.0 * np.sqrt(part)
        net24 = net_of(S, ii, "24h") - impact_bps / 100.0
        net_full = net_of(S, ii, "24h")
        low_liq = part > 0.10
        D["splits"][sp] = {
            "n": len(ev), "n_partial": int(low_liq.sum()), "share_partial": C.r_(float(low_liq.mean())),
            "participation_median": C.r_(float(np.median(part)), 6),
            "fill_ratio_median": C.r_(float(np.median(fill))),
            "net24_full_fill": stats(net_full, day_key(np.asarray(S["ts"])[ii])),
            "net24_vol_scaled": stats(net24, day_key(np.asarray(S["ts"])[ii])),
            "partial_net24": stats(net24[low_liq], day_key(np.asarray(S["ts"])[ii[low_liq]])),
            "full_net24_others": stats(net_full[~low_liq], day_key(np.asarray(S["ts"])[ii[~low_liq]])),
            "liquidity_filter_ports_20": run_port(S, C5, ii[~low_liq], sp, slots=20),
            "all_ports_20": run_port(S, C5, ii, sp, slots=20),
        }
    res["studies"]["D_liquidity"] = D

    # ══════════════════════════════════════════════════ E. 수익 예측 vs 상승 예측 분리
    import lightgbm as lgb
    from sklearn.metrics import roc_auc_score, brier_score_loss
    feat_cols = [f for f in EFEATS if f in S]

    def Xof(idx):
        M = np.empty((len(idx), len(feat_cols)), np.float32)
        for j, f in enumerate(feat_cols):
            M[:, j] = np.nan_to_num(np.asarray(S[f], np.float32)[idx], nan=0.0, posinf=0.0, neginf=0.0)
        return M

    mdev = split_mask(S, "DEV")
    rng = np.random.default_rng(68)
    dev_idx = np.where(mdev & np.isfinite(np.asarray(S["r_24h"])))[0]
    if dev_idx.size > 250000:
        dev_idx = rng.choice(dev_idx, 250000, replace=False)
    cost = np.asarray(S["cost_base"], float) / 100.0
    prof = (np.asarray(S["r_24h"], float) * 100.0 - cost) > 0
    mdl = lgb.LGBMClassifier(n_estimators=60, learning_rate=0.06, num_leaves=15,
                             min_child_samples=80, subsample=0.8, subsample_freq=1,
                             colsample_bytree=0.9, n_jobs=2, verbose=-1, random_state=68)
    Xdev = Xof(dev_idx)
    mdl.fit(Xdev, prof[dev_idx].astype(int))
    Eres = {"definition": "목표 A=P(+5% 24h 도달), 목표 B=비용차감 24h 순수익>0 (DEV 학습, OOS/RETRO 평가)",
            "n_dev": int(dev_idx.size), "splits": {}}
    for sp in ("OOS", "RETRO"):
        m = split_mask(S, sp) & np.isfinite(np.asarray(S["r_24h"]))
        idx = np.where(m)[0]
        if idx.size == 0:
            continue
        if idx.size > 120000:
            idx = np.random.default_rng(68).choice(idx, 120000, replace=False)
        p = mdl.predict_proba(Xof(idx))[:, 1]
        y = prof[idx].astype(int)
        y5 = (np.asarray(S["hit5_24h"], float)[idx] > 0.5).astype(int)
        p5 = np.asarray(S["p5_72h"], float)[idx]
        Eres["splits"][sp] = {
            "n": int(idx.size),
            "base_profit_rate": C.r_(float(y.mean())),
            "auc_profit_model": C.r_(float(roc_auc_score(y, p))) if 0 < y.sum() < y.size else None,
            "brier_profit": C.r_(float(brier_score_loss(y, p)), 6),
            "auc_hit5_model_on_profit": C.r_(float(roc_auc_score(y, y5))) if 0 < y.sum() < y.size else None,
            "auc_p5_on_hit5": C.r_(C.auc(p5, y5)),
            "corr_profit_p5": C.r_(C.spearman(p, p5)),
            "top5pct_profit_rate": C.r_(float(y[p >= np.quantile(p, 0.95)].mean())),
            "top5pct_net24": C.r_(float(np.nanmean(np.asarray(S["r_24h"], float)[idx][p >= np.quantile(p, 0.95)] * 100
                                                     - cost[idx][p >= np.quantile(p, 0.95)]))),
        }
        top = idx[p >= np.quantile(p, 0.95)]
        Eres["splits"][sp]["ports_top5pct_20"] = run_port(S, C5, top, sp, slots=20)
        # 비교: 같은 수의 p5 상위
        top5 = idx[np.argsort(-np.nan_to_num(p5, nan=-1))[:top.size]]
        Eres["splits"][sp]["ports_top_by_p5_20"] = run_port(S, C5, top5, sp, slots=20)
    res["studies"]["E_profit_vs_rise"] = Eres

    # ══════════════════════════════════════════════════ F. 확률 보정
    from sklearn.isotonic import IsotonicRegression
    from sklearn.linear_model import LogisticRegression
    Fres = {"definition": "C1 선택구간(p5_72h>=0.861486) 과신 — Platt·isotonic을 VAL에서 적합, OOS/RETRO로 평가",
            "splits": {}}
    val = split_mask(S, "VAL") & np.isfinite(np.asarray(S["p5_72h"], float))
    pv = np.asarray(S["p5_72h"], float)[val]
    yv = (np.asarray(S["t5"], float)[val] >= 0).astype(float)
    iso = IsotonicRegression(out_of_bounds="clip", y_min=0, y_max=1)
    iso.fit(pv, yv)
    platt = LogisticRegression(C=1e6, solver="lbfgs")
    platt.fit(pv.reshape(-1, 1), yv)
    for sp in ("VAL", "OOS", "RETRO"):
        m = split_mask(S, sp) & np.isfinite(np.asarray(S["p5_72h"], float))
        sel = m & (np.asarray(S["p5_72h"], float) >= CUT)
        idx = np.where(sel)[0]
        if idx.size == 0:
            continue
        p = np.asarray(S["p5_72h"], float)[idx]
        y = (np.asarray(S["t5"], float)[idx] >= 0).astype(float)
        pi = iso.predict(p)
        pp = platt.predict_proba(p.reshape(-1, 1))[:, 1]
        d = {"n": int(idx.size), "obs_hit5": C.r_(float(y.mean())),
             "mean_p_raw": C.r_(float(p.mean())), "mean_p_iso": C.r_(float(pi.mean())),
             "mean_p_platt": C.r_(float(pp.mean()))}
        for nm, v in (("raw", p), ("iso", pi), ("platt", pp)):
            e, bins = C.ece(v, y, k=5)
            d[f"ece_{nm}"] = C.r_(e)
            d[f"brier_{nm}"] = C.r_(float(np.mean((v - y) ** 2)), 6)
        d["selected_by_raw"] = int(idx.size)
        d["selected_by_iso_ge_0861"] = int((iso.predict(np.asarray(S["p5_72h"], float)[np.where(m)[0]]) >= CUT).sum())
        Fres["splits"][sp] = d
    Fres["platt_a"] = C.r_(float(platt.coef_[0][0]), 4)
    Fres["platt_b"] = C.r_(float(platt.intercept_[0]), 4)
    res["studies"]["F_calibration"] = Fres

    # ══════════════════════════════════════════════════ G. 상승 후 하락 위험
    mae_t = np.abs(np.asarray(S["mae_72h"], float) * 100)
    reg = lgb.LGBMRegressor(n_estimators=60, learning_rate=0.06, num_leaves=15,
                            min_child_samples=80, subsample=0.8, subsample_freq=1,
                            colsample_bytree=0.9, n_jobs=2, verbose=-1, random_state=68)
    okdev = dev_idx[np.isfinite(mae_t[dev_idx])]
    reg.fit(Xof(okdev), mae_t[okdev])
    G = {"definition": "MAE(72h) 회귀 DEV 학습 → OOS/RETRO 평가 · 고위험 필터 포트폴리오",
         "splits": {}}
    for sp in ("OOS", "RETRO"):
        m = split_mask(S, sp)
        idx = np.where(m)[0]
        pred = reg.predict(Xof(idx))
        yv_ = mae_t[idx]
        ok = np.isfinite(yv_)
        r_ = np.corrcoef(pred[ok], yv_[ok])[0, 1] if ok.sum() > 10 else None
        ev = E.get(sp) or []
        ii = np.array([x["i"] for x in ev], dtype=np.int64)
        pr = reg.predict(Xof(ii))
        lo = pr <= np.quantile(pr, 0.6)
        G["splits"][sp] = {
            "corr_mae": C.r_(float(r_)),
            "mae_pred_p50": C.r_(float(np.median(pred))),
            "events_low_risk_net24": stats(net_of(S, ii[lo], "24h"), day_key(np.asarray(S["ts"])[ii[lo]])),
            "events_high_risk_net24": stats(net_of(S, ii[~lo], "24h"), day_key(np.asarray(S["ts"])[ii[~lo]])),
            "ports_low_risk_20": run_port(S, C5, ii[lo], sp, slots=20),
            "ports_all_20": run_port(S, C5, ii, sp, slots=20),
        }
        # 최고가 이후 반납률 / 청산순서 (C1 사건)
        mfe = np.array([x["mfe72_pct"] for x in ev], float)
        r72 = np.array([(x["s72"]["ret_pct"] if x["s72"]["ret_pct"] is not None else np.nan) for x in ev])
        kinds = {}
        for x in ev:
            k = x["s72"]["kind"]
            kinds[k] = kinds.get(k, 0) + 1
        give = np.where(np.isfinite(mfe) & (mfe > 0), (1 - r72 / np.maximum(mfe, 1e-9)), np.nan)
        G["splits"][sp].update({
            "exit_kind": kinds,
            "giveback_median": C.r_(float(np.nanmedian(give))),
            "hit5_then_negative_24h_share": C.r_(float(np.nanmean(
                (np.asarray(S["hit5_24h"], float)[ii] > 0.5) & (net_of(S, ii, "24h") < 0)))),
            "mae_le_10pct_share": C.r_(float(np.nanmean(np.asarray(S["mae_24h"], float)[ii] <= -0.10))),
        })
    res["studies"]["G_drawdown_risk"] = G

    C.jsave(OUT / "strategies_ag.json", res)
    print(json.dumps({k: "ok" for k in res["studies"]}, ensure_ascii=False))
    return res


if __name__ == "__main__":
    main()
