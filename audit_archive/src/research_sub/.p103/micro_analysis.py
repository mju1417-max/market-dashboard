#!/usr/bin/env python3
"""분봉만 vs 분봉+호가·체결강도 — 동일 후보/동일 시점 비교 + 사후/사전 분리.
읽기 전용. 산출: research/.p103/micro_analysis.json
"""
import json, sqlite3, warnings, numpy as np, pandas as pd
from datetime import datetime, timezone, timedelta
from sklearn.linear_model import LogisticRegression, Ridge
from sklearn.preprocessing import StandardScaler
from sklearn.impute import SimpleImputer
from sklearn.pipeline import make_pipeline
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import GroupKFold
from scipy import stats

warnings.filterwarnings("ignore")
BASE = "<WORKSPACE>"
ST = f"{BASE}/scheduled-actions/📊-업비트-전진검증-채점/state"
KST = timezone(timedelta(hours=9))
COST_FLAT = 0.20


def load_ledger():
    rows = {}
    for line in open(f"{ST}/forward_trades_closed_archive.jsonl"):
        line = line.strip()
        if not line:
            continue
        t = json.loads(line)
        if t.get("status") == "closed" and t.get("pnl_pct") is not None:
            rows[t["id"]] = dict(t, _src="archive")
    for f in ("forward_trades_gen3.json", "forward_trades_zvol.json"):
        d = json.load(open(f"{ST}/{f}"))
        for t in d.get("closed", []):
            if t.get("status") == "closed" and t.get("pnl_pct") is not None:
                rows[t["id"]] = dict(t, _src=f)
    return list(rows.values())


def ep(iso):
    return int(datetime.strptime(iso[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


BAR = ["ret60", "intraday_pos", "logturn", "rng60", "vol60", "dist_hi60", "day_range"]
MIC = ["bar_top5_bp", "bar_all_bp", "spread_bp10", "logdepth", "bid_conc5_bp",
       "buy_ratio_bp", "netbuy_n", "n_trades", "logspan"]
TIME = ["hod_sin", "hod_cos"]


def prep(df):
    d = df.copy()
    d["logturn"] = np.log10(d["turnover60"].clip(lower=1))
    d["logdepth"] = np.log10(d["bid_depth5_krw"].clip(lower=1))
    d["logspan"] = np.log10(d["tick_span_s"].clip(lower=1))
    # net_buy: 300초 순매수를 거래대금 60분으로 정규화 (bp)
    d["netbuy_n"] = np.clip(d["net_buy_krw"] / d["turnover60"].clip(lower=1) * 1e4, -3000, 3000)
    hod = pd.to_datetime(d["ts_kst"]).dt.hour + pd.to_datetime(d["ts_kst"]).dt.minute / 60.0
    d["hod_sin"] = np.sin(2 * np.pi * hod / 24)
    d["hod_cos"] = np.cos(2 * np.pi * hod / 24)
    # 체결 비용: 왕복 수수료 0.10% + 측정 반스프레드 2회 (spread_bp10 = 0.1bp 단위 → % = /2000)
    d["half_spread_pct"] = d["spread_bp10"] / 2000.0
    d["cost_meas"] = 0.10 + 2 * d["half_spread_pct"]
    d["net60_flat"] = d["r60"] - COST_FLAT
    d["net60_meas"] = d["r60"] - d["cost_meas"]
    d["net120_flat"] = d["r120"] - COST_FLAT
    d["net120_meas"] = d["r120"] - d["cost_meas"]
    return d


def fit_auc(tr, te, feats, target):
    X = tr[feats].astype(float).replace([np.inf,-np.inf],np.nan).values
    y = tr[target].astype(int).values
    m = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), LogisticRegression(max_iter=2000, C=1.0))
    m.fit(X, y)
    p = m.predict_proba(te[feats].astype(float).replace([np.inf,-np.inf],np.nan).values)[:, 1]
    return roc_auc_score(te[target].astype(int).values, p), p


def cv_auc(d, feats, target, groups=None):
    y = d[target].astype(int).values
    g = d["market"].values if groups is None else groups
    aucs = []
    for tr, te in GroupKFold(n_splits=5).split(d, y, g):
        a, _ = fit_auc(d.iloc[tr], d.iloc[te], feats, target)
        aucs.append(a)
    return float(np.mean(aucs)), [round(a, 4) for a in aucs]


def main():
    p = pd.read_pickle(f"{BASE}/research/.p103/panel.pkl")
    p = prep(p)
    bar = p[p.ok_bar == True].copy()
    # GEN3 후보 (규칙 재현): 당일 레인지 하단 15% & 60분 ≤ −1.5% & 60분 거래대금 ≥ 1,000만원
    cand = bar[(bar.intraday_pos <= 0.15) & (bar.ret60 <= -1.5) & (bar.turnover60 >= 1e7)].copy()
    cand = cand.sort_values(["market", "ts"])
    cand["dt"] = cand.groupby("market")["ts"].diff().fillna(9999)
    cand = cand[cand.dt >= 1800].copy()          # 종목별 30분 쿨다운

    res = {"built_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
           "window": {"first": p.ts.map(lambda x: datetime.fromtimestamp(x, KST).strftime("%Y-%m-%dT%H:%M")).min(),
                      "last": p.ts.map(lambda x: datetime.fromtimestamp(x, KST).strftime("%Y-%m-%dT%H:%M")).max()},
           "panel_rows": int(len(p)), "bar_ready": int(len(bar)), "gen3_candidates": int(len(cand))}

    # ── 후보 표본 특성
    c60 = cand[cand.ok60 == True].copy()
    c120 = cand[cand.ok120 == True].copy()
    res["cand_sample"] = {
        "n": int(len(cand)), "n_ok60": int(len(c60)), "n_ok120": int(len(c120)),
        "markets": int(cand.market.nunique()), "buckets": int(cand.ts.nunique()),
        "tick_fill_pct": round(100 * float(cand.buy_ratio_bp.notna().mean()), 1),
        "r60": {"n": int(len(c60)), "mean": round(float(c60.r60.mean()), 3), "win_pct": round(100 * float((c60.r60 > 0).mean()), 1),
                "net_flat_mean": round(float(c60.net60_flat.mean()), 3), "net_meas_mean": round(float(c60.net60_meas.mean()), 3),
                "net_flat_win_pct": round(100 * float((c60.net60_flat > 0).mean()), 1)},
        "r120": {"n": int(len(c120)), "mean": round(float(c120.r120.mean()), 3), "win_pct": round(100 * float((c120.r120 > 0).mean()), 1),
                 "net_flat_mean": round(float(c120.net120_flat.mean()), 3), "net_meas_mean": round(float(c120.net120_meas.mean()), 3)},
        "cost_meas": {"p10": round(float(cand.cost_meas.quantile(.1)), 3), "p50": round(float(cand.cost_meas.median()), 3),
                      "p90": round(float(cand.cost_meas.quantile(.9)), 3),
                      "share_above_flat_pct": round(100 * float((cand.cost_meas > COST_FLAT).mean()), 1)},
        "spread_bp10": {"p10": float(cand.spread_bp10.quantile(.1)), "p50": float(self_med := cand.spread_bp10.median()), "p90": float(cand.spread_bp10.quantile(.9))},
        "fill_feasible_pct": round(100 * float(((cand.spread_bp10 <= 100) & (cand.bid_depth5_krw >= 1e6)).mean()), 1),
    }

    # ── 단변량 AUC (후보 60분 net>0 / 방향)
    def univ(d, feats, target):
        out = {}
        y = d[target].astype(int).values
        for f in feats:
            x = d[f].astype(float).values
            m = ~np.isnan(x)
            if m.sum() < 50 or len(np.unique(y[m])) < 2:
                out[f] = None
                continue
            out[f] = round(float(roc_auc_score(y[m], x[m])), 3)
        return out

    d_dir = c60[c60.buy_ratio_bp.notna()].copy()
    res["univariate_auc"] = {
        "target": "r60>0(방향, 원수익>0)",
        "n": int(len(d_dir)),
        "bar": univ(d_dir, BAR, (d_dir.r60 > 0).astype(int).rename("y") if False else "y_dir"),
    } if False else {}

    d_dir = d_dir.assign(y_dir=(d_dir.r60 > 0).astype(int), y_net=(d_dir.net60_flat > 0).astype(int))
    res["univariate_auc"] = {
        "target_dir": "r60>0",
        "target_net": "r60-0.20>0",
        "n": int(len(d_dir)),
        "dir": {**{f: None for f in BAR + MIC}, **univ(d_dir, BAR + MIC, "y_dir")},
        "net": {**{f: None for f in BAR + MIC}, **univ(d_dir, BAR + MIC, "y_net")},
    }

    # ── 모델 비교: BAR vs BAR+MIC vs BAR+TIME vs BAR+MIC+TIME (GroupKFold by market)
    def cmp(d, target="y_net", label=""):
        d = d.assign(y_dir=(d.r60 > 0).astype(int), y_net=(d.net60_flat > 0).astype(int))
        d = d[d.buy_ratio_bp.notna()].copy()
        out = {"label": label, "n": int(len(d)), "pos_rate": round(float(d[target].mean()), 3)}
        for name, feats in [("bar", BAR), ("bar+micro", BAR + MIC), ("bar+time", BAR + TIME),
                            ("bar+micro+time", BAR + MIC + TIME), ("micro_only", MIC)]:
            a, folds = cv_auc(d, feats, target)
            out[name] = {"cv_auc": round(a, 4), "folds": folds}
        return out

    res["model_cv"] = {
        "candidates_target_net": cmp(c120, "y_net", "GEN3후보·60분 순수익>0"),
        "candidates_target_dir": cmp(c120, "y_dir", "GEN3후보·60분 방향"),
    }
    # 전체 격자에서도 (표본 큼)
    all60 = bar[bar.ok60 == True].assign(y_dir=lambda x: (x.r60 > 0).astype(int), y_net=lambda x: (x.net60_flat > 0).astype(int))
    res["model_cv"]["all_grid_target_net"] = cmp(all60, "y_net", "전체격자·60분 순수익>0")
    res["model_cv"]["all_grid_target_dir"] = cmp(all60, "y_dir", "전체격자·60분 방향")

    # ── 변동성(크기) 설명력: |r60| 상위 20% 분류
    def size_cmp(d):
        d = d.assign(y_size=(d.r60.abs() >= d.r60.abs().quantile(0.8)).astype(int))
        d = d[d.buy_ratio_bp.notna()].copy()
        out = {"n": int(len(d)), "pos_rate": round(float(d.y_size.mean()), 3)}
        for name, feats in [("bar", BAR), ("bar+micro", BAR + MIC), ("micro_only", MIC)]:
            a, folds = cv_auc(d, feats, "y_size")
            out[name] = {"cv_auc": round(a, 4)}
        return out

    res["model_cv"]["all_grid_target_size"] = size_cmp(all60)

    # ── 전진 시간분할 (IS: 06:00 이전 / OOS: 06:00 이후)
    cut = ep("2026-11-28T06:00:00")
    def fwd(d, target="y_net"):
        d = d[d.buy_ratio_bp.notna()].copy()
        tr = d[d.ts < cut]; te = d[d.ts >= cut]
        if len(tr) < 60 or len(te) < 40 or len(np.unique(tr[target])) < 2 or len(np.unique(te[target])) < 2:
            return {"note": "표본 부족", "tr": len(tr), "te": len(te)}
        out = {"train_n": int(len(tr)), "test_n": int(len(te)),
               "train_pos": round(float(tr[target].mean()), 3), "test_pos": round(float(te[target].mean()), 3)}
        scores = {}
        for name, feats in [("bar", BAR), ("bar+micro", BAR + MIC)]:
            a, p = fit_auc(tr, te, feats, target)
            out[name] = {"auc": round(a, 4)}
            scores[name] = p
        # 사전(ex-ante): IS 점수 90/95/99퍼센트 → 그 문턱을 OOS에 그대로
        d2 = te.copy()
        for name in scores:
            trm = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), LogisticRegression(max_iter=2000))
            feats = BAR if name == "bar" else BAR + MIC
            trm.fit(tr[feats].astype(float).values, tr[target].astype(int).values)
            s_tr = trm.predict_proba(tr[feats].astype(float).values)[:, 1]
            s_te = scores[name]
            entry = {}
            for q in (0.90, 0.95, 0.99):
                thr = float(np.quantile(s_tr, q))
                sel = d2[s_te >= thr]
                entry[f"top{int(round((1-q)*100))}pct_exante"] = {
                    "thr_is": round(thr, 4), "n": int(len(sel)),
                    "net_flat_mean": round(float(sel.net60_flat.mean()), 3) if len(sel) else None,
                    "net_meas_mean": round(float(sel.net60_meas.mean()), 3) if len(sel) else None,
                    "win_pct": round(100 * float((sel.net60_flat > 0).mean()), 1) if len(sel) else None}
            # 사전(순위형): OOS 점수 상위 1/5/10%
            for q in (0.99, 0.95, 0.90):
                thr = float(np.quantile(s_te, q))
                sel = d2[s_te >= thr]
                entry[f"top{int(round((1-q)*100))}pct_oos_rank"] = {
                    "n": int(len(sel)), "net_flat_mean": round(float(sel.net60_flat.mean()), 3) if len(sel) else None,
                    "win_pct": round(100 * float((sel.net60_flat > 0).mean()), 1) if len(sel) else None}
            # 사후(post-hoc): OOS 실현 순손익 상위 1/5/10%
            for q in (0.99, 0.95, 0.90):
                thr = float(np.quantile(d2.net60_flat, q))
                sel = d2[d2.net60_flat >= thr]
                entry[f"top{int(round((1-q)*100))}pct_posthoc"] = {
                    "n": int(len(sel)), "net_flat_mean": round(float(sel.net60_flat.mean()), 3),
                    "win_pct": round(100 * float((sel.net60_flat > 0).mean()), 1)}
            entry["baseline_all"] = {"n": int(len(d2)), "net_flat_mean": round(float(d2.net60_flat.mean()), 3),
                                     "win_pct": round(100 * float((d2.net60_flat > 0).mean()), 1)}
            out[name] = {**out[name], "selection": entry}
        return out

    res["forward_split"] = {
        "cut": "2026-11-28T06:00",
        "candidates_net": fwd(c120.assign(y_net=(c120.net60_flat > 0).astype(int), y_dir=(c120.r60 > 0).astype(int))),
        "all_grid_net": fwd(all60.assign(y_net=(all60.net60_flat > 0).astype(int), y_dir=(all60.r60 > 0).astype(int))),
    }

    # ── 체결 가능 게이트: 스프레드·깊이로 거른 뒤 순손익
    def gate_test(d):
        out = {}
        base = d.net60_flat.mean()
        out["baseline"] = {"n": int(len(d)), "net_flat_mean": round(float(base), 3), "net_meas_mean": round(float(d.net60_meas.mean()), 3)}
        for spread_cap in (50, 100, 200):
            sel = d[(d.spread_bp10 <= spread_cap) & (d.bid_depth5_krw >= 1e6)]
            out[f"spread<={spread_cap/10}bp_depth>=1M"] = {
                "n": int(len(sel)), "share_pct": round(100 * len(sel) / len(d), 1),
                "net_flat_mean": round(float(sel.net60_flat.mean()), 3) if len(sel) else None,
                "net_meas_mean": round(float(sel.net60_meas.mean()), 3) if len(sel) else None,
                "win_pct": round(100 * float((sel.net60_flat > 0).mean()), 1) if len(sel) else None}
        # 사전 규칙: buy_ratio 상위 절반
        for thr in (5000, 5500, 6000):
            sel = d[d.buy_ratio_bp >= thr]
            out[f"buy_ratio>={thr}bp"] = {
                "n": int(len(sel)), "net_flat_mean": round(float(sel.net60_flat.mean()), 3) if len(sel) else None,
                "win_pct": round(100 * float((sel.net60_flat > 0).mean()), 1) if len(sel) else None}
        return out

    res["fill_gate"] = {"candidates": gate_test(c120), "all_grid": gate_test(all60)}

    # ── 실제 원장 진입 (동일 후보 = 실제 진입) 대조
    led = [t for t in load_ledger() if t.get("entry_ts")]
    w0, w1 = p.ts.min(), p.ts.max()
    led_in = [t for t in led if w0 <= ep(t["entry_ts"]) <= w1]
    buckets = np.sort(p.ts.unique())
    rows = []
    for t in led_in:
        e = ep(t["entry_ts"])
        prev = buckets[buckets <= e]
        if len(prev) == 0:
            continue
        b = int(prev[-1])
        m = p[(p.market == t["symbol"]) & (p.ts == b)]
        if m.empty:
            continue
        m = m.iloc[0]
        rows.append({"id": t["id"], "symbol": t["symbol"], "entry_ts": t["entry_ts"], "bucket": int(b),
                     "lag_s": e - b, "pnl_pct": t["pnl_pct"], "exit_reason": t.get("exit_reason"),
                     "buy_ratio_bp": None if pd.isna(m.buy_ratio_bp) else int(m.buy_ratio_bp),
                     "spread_bp10": None if pd.isna(m.spread_bp10) else int(m.spread_bp10),
                     "bar_top5_bp": None if pd.isna(m.bar_top5_bp) else int(m.bar_top5_bp),
                     "bid_depth5_krw": None if pd.isna(m.bid_depth5_krw) else int(m.bid_depth5_krw),
                     "ret60": None if pd.isna(m.get("ret60")) else round(float(m.ret60), 2),
                     "intraday_pos": None if pd.isna(m.intraday_pos) else round(float(m.intraday_pos), 3),
                     "cost_meas": round(float(m.cost_meas), 3) if not pd.isna(m.spread_bp10) else None})
    res["ledger_entries_in_window"] = {"n": len(rows), "rows": rows}
    if rows:
        df = pd.DataFrame(rows)
        df["ok"] = df.pnl_pct > 0
        res["ledger_entries_in_window"]["summary"] = {
            "n": int(len(df)), "wins": int(df.ok.sum()), "sum_pnl": round(float(df.pnl_pct.sum()), 3),
            "tick_fill_pct": round(100 * float(df.buy_ratio_bp.notna().mean()), 1),
            "corr_buyratio_pnl": round(float(stats.spearmanr(df.buy_ratio_bp.dropna(), df.loc[df.buy_ratio_bp.notna(), "pnl_pct"]).statistic), 3)
            if df.buy_ratio_bp.notna().sum() > 5 else None,
            "corr_spread_cost": round(float(df.cost_meas.mean()), 3) if df.cost_meas.notna().any() else None,
        }

    json.dump(res, open(f"{BASE}/research/.p103/micro_analysis.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: res[k] for k in ("window", "panel_rows", "bar_ready", "gen3_candidates", "cand_sample")}, ensure_ascii=False, indent=1))
    print(json.dumps(res["univariate_auc"], ensure_ascii=False, indent=1))
    print(json.dumps({k: {kk: (vv if kk != "folds" else None) for kk, vv in v.items()} if isinstance(v, dict) else v for k, v in res["model_cv"].items()}, ensure_ascii=False, indent=1)[:3000])
    print(json.dumps(res["forward_split"], ensure_ascii=False, indent=1)[:4000])
    print(json.dumps(res["fill_gate"], ensure_ascii=False, indent=1)[:1500])


if __name__ == "__main__":
    main()
