#!/usr/bin/env python3
"""P99 파일럿 C 분석: 호가·체결강도 특징이 기존 1분봉 특징과 겹치지 않는 정보인지 검정.

- 대조 1: 같은 스냅숏 시점의 횡단면 Spearman(마이크로 특징 vs 1분봉 특징)
- 대조 2: 1분봉 특징으로 마이크로 특징을 횡단면 회귀 → R²(설명된 분산). 1-R² = 새 정보 몫
- 대조 3: 전방 10/30분 수익률과의 Spearman(원값·1분봉 잔차), 그리고 +5% 도달률
"""
import json, sqlite3, numpy as np, datetime as dt, itertools, os

D = "<WORKSPACE>/research/.p99_up_micro"
DB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KST = dt.timezone(dt.timedelta(hours=9))
MICRO = ["bar_top5", "bar_all", "spread_bps", "bid_depth_krw5_log", "bid_conc5",
         "buy_ratio_60s", "net_buy_krw_60s_log", "trade_krw_60s_log", "n_60s",
         "buy_ratio_300s", "net_buy_krw_300s_log", "trade_krw_300s_log", "n_300s"]
CANDLE = ["ret5", "ret60", "log_tv60", "vcontract", "range_pos", "dist_high60"]


def spearman(a, b):
    ok = np.isfinite(a) & np.isfinite(b)
    if ok.sum() < 12:
        return None
    x, y = a[ok], b[ok]
    rx = np.argsort(np.argsort(x)).astype(float)
    ry = np.argsort(np.argsort(y)).astype(float)
    rx -= rx.mean(); ry -= ry.mean()
    den = np.sqrt((rx ** 2).sum() * (ry ** 2).sum())
    return float((rx * ry).sum() / den) if den > 0 else None


def kst_iso(epoch):
    return dt.datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%dT%H:%M:00")


def candle_feats(ref_ts, max_lag_min=30):
    """ref_ts 직전(최대 max_lag_min분 이내) 마지막 1분봉까지로 시장별 특징 계산.
    upbit_1m.db는 무거래 분봉이 없어 특정 분에 봉이 없는 종목이 많으므로 '마지막 봉' 기준으로 정렬한다."""
    c = sqlite3.connect("file:" + DB + "?mode=ro", uri=True)
    lo = kst_iso(int(ref_ts) - 24 * 60 * 60)
    hi = kst_iso(int(ref_ts))
    rows = c.execute("select market,ts_kst,high,low,close,trade_price,volume from candles_1m "
                     "where ts_kst > ? and ts_kst <= ? order by market,ts_kst",
                     (lo, hi)).fetchall()
    c.close()
    by = {}
    for m, t, h, l, cl, tp, v in rows:
        by.setdefault(m, []).append((t, h, l, cl, tp, v))
    ref_s = kst_iso(int(ref_ts))
    out = {}
    for m, arr in by.items():
        arr = arr[-61:]                      # 종목별 마지막 61봉
        # 마지막 봉이 ref 이내 & max_lag_min 이내
        last_t = dt.datetime.fromisoformat(arr[-1][0]).replace(tzinfo=KST)
        if (int(ref_ts) - last_t.timestamp()) > max_lag_min * 60:
            continue
        if len(arr) < 61:
            continue
        h = np.array([a[1] for a in arr]); l = np.array([a[2] for a in arr])
        c_ = np.array([a[3] for a in arr]); tp = np.array([a[4] for a in arr])
        v = np.array([a[5] for a in arr])
        tv = tp * v
        r1 = np.diff(np.log(np.maximum(c_, 1e-12)))
        pv1 = np.concatenate([[0.], np.cumsum(r1)])
        pv2 = np.concatenate([[0.], np.cumsum(r1 * r1)])
        pv = np.concatenate([[0.], np.cumsum(tv)])
        i = len(arr) - 1
        ret5 = c_[i] / c_[i - 5] - 1
        ret60 = c_[i] / c_[i - 60] - 1

        def stdw(w):
            a = max(i - w, 0); n = max(i - a, 1)
            m_ = (pv1[i] - pv1[a]) / n
            return np.sqrt(max((pv2[i] - pv2[a]) / n - m_ * m_, 0))
        vcontract = stdw(15) / max(stdw(60), 1e-6)
        wh = h[i - 59:i + 1].max(); wl = l[i - 59:i + 1].min()
        out[m] = {"ret5": ret5, "ret60": ret60, "log_tv60": float(np.log1p(pv[i + 1] - pv[i - 59])),
                  "vcontract": float(vcontract), "range_pos": float((c_[i] - wl) / max(wh - wl, 1e-9)),
                  "dist_high60": float(c_[i] / wh - 1), "close": float(c_[i]),
                  "bar_ts": arr[-1][0], "bar_lag_sec": int(int(ref_ts) - last_t.timestamp()),
                  "span_min": round((last_t.timestamp() - dt.datetime.fromisoformat(
                      arr[0][0]).replace(tzinfo=KST).timestamp()) / 60.0, 1)}
    return out


def forward_returns(snaps, max_lag_min=30):
    """각 스냅숏의 기준봉(마지막 1분봉) 종가 대비 hz분 뒤 '그 시점까지의 마지막 봉' 종가 수익률."""
    c = sqlite3.connect("file:" + DB + "?mode=ro", uri=True)
    out = {}
    for s in snaps:
        ref = int(s["orderbook_ts"] // 60 * 60)
        rows = c.execute("select market,ts_kst,close from candles_1m where ts_kst > ? and ts_kst <= ? "
                         "order by market,ts_kst",
                         (kst_iso(ref - 120 * 60), kst_iso(ref + 65 * 60))).fetchall()
        by = {}
        for m, t, cl in rows:
            by.setdefault(m, []).append((t, cl))
        f = {}
        for m, arr in by.items():
            base = None
            for t, cl in arr:
                if t <= kst_iso(ref):
                    base = (t, cl)
            if not base:
                continue
            base_ts = dt.datetime.fromisoformat(base[0]).replace(tzinfo=KST).timestamp()
            if (ref - base_ts) > max_lag_min * 60:
                continue
            r = {}
            for hz in (10, 30, 60):
                tgt_lim = base_ts + hz * 60
                cand = [(t, cl) for t, cl in arr if base_ts < dt.datetime.fromisoformat(t).replace(
                    tzinfo=KST).timestamp() <= tgt_lim]
                r[f"fwd{hz}"] = (cand[-1][1] / base[1] - 1) if cand else None
            hor = [(t, cl) for t, cl in arr if base_ts < dt.datetime.fromisoformat(t).replace(
                tzinfo=KST).timestamp() <= base_ts + 3600]
            r["max_up60"] = (max(cl for _, cl in hor) / base[1] - 1) if hor else None
            f[m] = r
        out[s["tag"]] = f
    c.close()
    return out


def main():
    snaps = json.load(open(f"{D}/snapshots.json"))
    fwd = forward_returns(snaps)
    res = {"snapshots": [{"tag": s["tag"], "t_kst": s["t_kst"], "orderbook_ts": s["orderbook_ts"],
                          "elapsed_sec": s["elapsed_sec"],
                          "median_orderbook_lag_sec": None} for s in snaps], "per_snapshot": []}
    pooled = {k: {"micro": [], "fwd": []} for k in MICRO}
    for s in snaps:
        ob, tk = s["orderbook"], s["ticks"]
        ref = int(s["orderbook_ts"] // 60 * 60)
        cf_all = candle_feats(ref)
        dense = {m: v for m, v in cf_all.items() if v.get("span_min", 1e9) <= 180}
        lag = {m: v for m, v in cf_all.items() if v.get("span_min", 1e9) > 180}
        cf = dense
        mk = sorted(set(ob) & set(cf))
        X = {k: np.full(len(mk), np.nan) for k in MICRO}
        Y = {k: np.full(len(mk), np.nan) for k in CANDLE}
        for j, m in enumerate(mk):
            o = ob.get(m, {}); t = tk.get(m, {}); c_ = cf[m]
            X["bar_top5"][j] = o.get("bar_top5") if o.get("bar_top5") is not None else np.nan
            X["bar_all"][j] = o.get("bar_all") if o.get("bar_all") is not None else np.nan
            X["spread_bps"][j] = o.get("spread_bps") if o.get("spread_bps") is not None else np.nan
            X["bid_depth_krw5_log"][j] = np.log1p(o.get("bid_depth_krw5") or 0)
            X["bid_conc5"][j] = o.get("bid_conc5") if o.get("bid_conc5") is not None else np.nan
            for w in ("60s", "300s"):
                br = t.get(f"buy_ratio_{w}")
                X[f"buy_ratio_{w}"][j] = br if br is not None else np.nan
                X[f"net_buy_krw_{w}_log"][j] = (np.sign(t.get(f"net_buy_krw_{w}", 0)) *
                                                np.log1p(abs(t.get(f"net_buy_krw_{w}", 0))))
                X[f"trade_krw_{w}_log"][j] = np.log1p(t.get(f"trade_krw_{w}", 0) or 0)
                X[f"n_{w}"][j] = t.get(f"n_{w}", 0) or 0
            for k in CANDLE:
                Y[k][j] = c_[k]
        fw = fwd.get(s["tag"], {})
        F10 = np.array([fw.get(m, {}).get("fwd10") if fw.get(m, {}).get("fwd10") is not None else np.nan
                        for m in mk])
        F30 = np.array([fw.get(m, {}).get("fwd30") if fw.get(m, {}).get("fwd30") is not None else np.nan
                        for m in mk])
        F60 = np.array([fw.get(m, {}).get("fwd60") if fw.get(m, {}).get("fwd60") is not None else np.nan
                        for m in mk])
        MUP = np.array([fw.get(m, {}).get("max_up60") if fw.get(m, {}).get("max_up60") is not None
                        else np.nan for m in mk])
        rec = {"tag": s["tag"], "n_markets_joined": len(mk), "n_sparse_excluded": len(lag),
               "median_bar_span_min": round(float(np.median([cf[m]["span_min"] for m in mk])), 1)
               if mk else None,
               "tick_coverage": {w: int((X[f"n_{w}"] > 0).sum()) for w in ("60s", "300s")},
               "corr_micro_candle": {}, "explained_R2": {}, "pred": {}}
        Ys = np.column_stack([Y[k] for k in CANDLE])
        for k in MICRO:
            rec["corr_micro_candle"][k] = {c: (round(spearman(X[k], Y[c]), 3)
                                               if spearman(X[k], Y[c]) is not None else None)
                                           for c in CANDLE}
            ok = np.isfinite(X[k]) & np.isfinite(Ys).all(1)
            if ok.sum() >= 30:
                A = np.column_stack([np.ones(ok.sum()), Ys[ok]])
                b, *_ = np.linalg.lstsq(A, X[k][ok], rcond=None)
                pred = A @ b
                ss_res = ((X[k][ok] - pred) ** 2).sum()
                ss_tot = ((X[k][ok] - X[k][ok].mean()) ** 2).sum()
                rec["explained_R2"][k] = round(float(1 - ss_res / ss_tot), 3) if ss_tot > 0 else None
            else:
                rec["explained_R2"][k] = None
            # 전방 수익률 예측(원값·1분봉 잔차)
            resid = np.full(len(mk), np.nan)
            if ok.sum() >= 30:
                A_all = np.column_stack([np.ones(len(mk)), Ys])
                bi, *_ = np.linalg.lstsq(np.nan_to_num(A_all[ok]), X[k][ok], rcond=None)
                resid = X[k] - np.nan_to_num(A_all) @ bi
            p = {"rho_fwd10": spearman(X[k], F10), "rho_fwd30": spearman(X[k], F30),
                 "rho_fwd60": spearman(X[k], F60),
                 "rho_resid_fwd10": spearman(resid, F10), "rho_resid_fwd30": spearman(resid, F30),
                 "rho_resid_fwd60": spearman(resid, F60)}
            rec["pred"][k] = {a: (round(b_, 3) if b_ is not None else None) for a, b_ in p.items()}
            pooled[k]["micro"].append(X[k]); pooled[k]["fwd"].append(F10)
        # 기준: 1분봉 특징 자체의 전방 예측력
        rec["baseline_candle_pred"] = {c: {"rho_fwd10": spearman(Y[c], F10),
                                           "rho_fwd30": spearman(Y[c], F30),
                                           "rho_fwd60": spearman(Y[c], F60)} for c in CANDLE}
        rec["fwd_dist"] = {"fwd10_mean_pct": round(float(np.nanmean(F10) * 100), 3),
                           "fwd60_mean_pct": round(float(np.nanmean(F60) * 100), 3),
                           "n_fwd10": int(np.isfinite(F10).sum()),
                           "max_up60_hit5_share": round(float(np.nanmean(MUP >= 0.05)), 3)
                           if np.isfinite(MUP).any() else None}
        res["per_snapshot"].append(rec)
        print("done", s["tag"], flush=True)

    # 스냅숏 간 안정성: 같은 특징의 순위 상관이 스냅숏 사이에서 유지되는지
    if len(snaps) > 1:
        stab = {}
        base = res["per_snapshot"][0]
        for rec in res["per_snapshot"][1:]:
            stab[rec["tag"]] = {k: (round(np.mean([abs(rec["corr_micro_candle"][k][c] or 0)
                                                   for c in CANDLE]), 3)) for k in MICRO}
        res["mean_abs_corr_with_candle_by_snapshot"] = stab

    with open(f"{D}/analysis.json", "w") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps(res["per_snapshot"][0]["corr_micro_candle"], ensure_ascii=False, indent=1))
    print("saved", f"{D}/analysis.json")


if __name__ == "__main__":
    main()
