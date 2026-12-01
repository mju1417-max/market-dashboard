#!/usr/bin/env python3
"""P100 — 장세 손실차단 게이트: 단변량 진단 + IS/OOS 검증 (읽기 전용).

입력: research/p100/regime_trades_20261128.csv (p100_regime_prep.py 산출)
출력: research/evaluation_summaries/p100_regime_loss_gate_20261128.json (백데이터)
      research/p100/p100_console.txt (콘솔 요약)
"""
import json
import os

import numpy as np
import pandas as pd

WS = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV = os.path.join(WS, "research", "p100", "regime_trades_20261128.csv")
OUT = os.path.join(WS, "research", "evaluation_summaries", "p100_regime_loss_gate_20261128.json")
SPLIT = "2026-11-25T00:00:00"          # IS: < split, OOS: >= split (시간순 단일 컷)
RNG = np.random.default_rng(20261128)
LOG = []


def log(*a):
    s = " ".join(str(x) for x in a)
    print(s, flush=True)
    LOG.append(s)


def metrics(df, col="pnl_pct"):
    p = df[col].dropna().values
    n = len(p)
    if n == 0:
        return {"n": 0}
    w = p[p > 0]
    l = p[p <= 0]
    gp = float(w.sum())
    gl = float(l.sum())
    cum = np.cumsum(p)
    dd = float(np.max(np.maximum.accumulate(cum) - cum)) if n else 0.0
    # 자본 기준(전액 순차 복리) MDD — 참고용
    eq = np.cumprod(1 + p / 100.0)
    eqdd = float(np.max(np.maximum.accumulate(eq) / eq - 1) * 100)
    return {
        "n": int(n),
        "wins": int(len(w)),
        "win_rate_pct": round(100 * len(w) / n, 2),
        "sum_pnl_pct": round(float(p.sum()), 4),
        "avg_pnl_pct": round(float(p.mean()), 5),
        "avg_win_pct": round(float(w.mean()), 4) if len(w) else None,
        "avg_loss_pct": round(float(l.mean()), 4) if len(l) else None,
        "payoff": round(float(w.mean() / -l.mean()), 3) if len(w) and len(l) else None,
        "profit_factor": round(gp / -gl, 4) if gl < 0 else None,
        "max_win": round(float(p.max()), 3),
        "max_loss": round(float(p.min()), 3),
        "mdd_cum_pctp": round(dd, 3),
        "mdd_equity_pct": round(eqdd, 3),
    }


def block_boot_ci(df, col="pnl_pct", n_boot=4000, by="day"):
    """일 단위 블록 부트스트랩 평균 CI(95%)."""
    if by == "day":
        keys = df["entry_ts_kst"].str[:10].values
    else:
        keys = df["entry_ts_kst"].str[:13].values
    if len(df) < 5:
        return None, None
    groups = pd.Series(df[col].values).groupby(keys)
    means = groups.mean().values
    ns = groups.size().values
    idx = np.arange(len(means))
    out = []
    for _ in range(n_boot):
        pick = RNG.choice(idx, size=len(idx), replace=True)
        w = ns[pick]
        out.append(float((means[pick] * w).sum() / w.sum()))
    return round(float(np.percentile(out, 2.5)), 4), round(float(np.percentile(out, 97.5)), 4)


def boot_diff(df_base, keep_mask, n_boot=4000):
    """게이트 적용 후 평균 순손익 − 전체 평균의 일 단위 블록 부트스트랩 차이 CI."""
    d = df_base.assign(_keep=keep_mask).dropna(subset=["pnl_pct"])
    days = d["entry_ts_kst"].str[:10].values
    ud = sorted(set(days))
    stat = []
    for _ in range(n_boot):
        pick = RNG.choice(ud, size=len(ud), replace=True)
        parts = [d[days == p] for p in pick]
        x = pd.concat(parts, ignore_index=True)
        k = x[x._keep]
        if len(k) < 3:
            continue
        stat.append(k.pnl_pct.mean() - x.pnl_pct.mean())
    if not stat:
        return None, None
    return round(float(np.percentile(stat, 2.5)), 4), round(float(np.percentile(stat, 97.5)), 4)


FEATURES = [
    "btc_ret_15m", "btc_ret_60m", "btc_ret_240m", "btc_ret_1440m",
    "btc_vol_60m", "btc_vol_240m", "btc_dd_24h", "btc_up_24h",
    "btc_ma60_gap", "btc_ma360_gap",
    "mkt_med_15m", "mkt_med_60m", "mkt_med_240m",
    "mkt_mean_60m", "mkt_mean_240m",
    "breadth_15m", "breadth_60m", "breadth_240m", "breadth_delta_15_60",
    "disp_60m", "disp_240m", "alt_minus_btc_60m",
    "act_ratio_60m", "log_act_60m", "entries_60m",
]

MAXDIR = {"btc_ret_15m": "low", "btc_ret_60m": "low", "btc_ret_240m": "low", "btc_ret_1440m": "low",
          "btc_vol_60m": "high", "btc_vol_240m": "high", "btc_dd_24h": "low", "btc_up_24h": "high",
          "btc_ma60_gap": "low", "btc_ma360_gap": "low",
          "mkt_med_15m": "low", "mkt_med_60m": "low", "mkt_med_240m": "low",
          "mkt_mean_60m": "low", "mkt_mean_240m": "low",
          "breadth_15m": "low", "breadth_60m": "low", "breadth_240m": "low",
          "breadth_delta_15_60": "low", "disp_60m": "high", "disp_240m": "high",
          "alt_minus_btc_60m": "low", "act_ratio_60m": "high", "log_act_60m": "high",
          "entries_60m": "high"}


def univariate(df_is, df_oos, feat, direction, q):
    v = df_is[feat]
    thr = float(np.nanquantile(v, q / 100.0))
    if direction == "low":
        m_is = df_is[feat] <= thr
        m_oos = df_oos[feat] <= thr
    else:
        m_is = df_is[feat] >= thr
        m_oos = df_oos[feat] >= thr
    return thr, m_is, m_oos


def main():
    df = pd.read_csv(CSV)
    df = df[df["pnl_pct"].notna()].copy()
    df["day"] = df["entry_ts_kst"].str[:10]
    df["is_is"] = df["entry_ts_kst"] < SPLIT
    isd, oos = df[df.is_is].copy(), df[~df.is_is].copy()
    log("=" * 78)
    log(f"P100 장세 손실차단 게이트 — 원장 {len(df)}건 / IS {len(isd)} / OOS {len(oos)}")
    log(f"기간 IS {isd.entry_ts_kst.min()}~{isd.entry_ts_kst.max()}  OOS {oos.entry_ts_kst.min()}~{oos.entry_ts_kst.max()}")
    log("전체:", json.dumps(metrics(df), ensure_ascii=False))
    log("IS  :", json.dumps(metrics(isd), ensure_ascii=False))
    log("OOS :", json.dumps(metrics(oos), ensure_ascii=False))
    for t, g in df.groupby("track"):
        log(f"  track {t}: {json.dumps(metrics(g), ensure_ascii=False)}")
    log("\n[일별]")
    for d, g in df.groupby("day"):
        log(f"  {d} n={len(g):3d} mean={g.pnl_pct.mean():+.4f}% sum={g.pnl_pct.sum():+8.2f}% "
            f"win={100*(g.pnl_pct>0).mean():.0f}% btc60={g.btc_ret_60m.mean():+.2f}% "
            f"br60={g.breadth_60m.mean():.3f} vol60={g.btc_vol_60m.mean():.3f}")

    # ---------------- 단변량
    rows = []
    for feat in FEATURES:
        d = MAXDIR[feat]
        for q in (10, 20, 30, 40, 50, 60, 70, 80, 90):
            thr, m_is, m_oos = univariate(isd, oos, feat, d, q)
            a, b = metrics(isd[m_is]), metrics(oos[m_oos])
            if a["n"] < 30 or b["n"] < 30:
                continue
            rows.append({
                "feature": feat, "dir": d, "q": q, "thr": round(thr, 4),
                "is_block_n": a["n"], "is_block_mean": a["avg_pnl_pct"],
                "is_keep_mean": metrics(isd[~m_is])["avg_pnl_pct"],
                "is_block_sum": a["sum_pnl_pct"],
                "oos_block_n": b["n"], "oos_block_mean": b["avg_pnl_pct"],
                "oos_keep_mean": metrics(oos[~m_oos])["avg_pnl_pct"],
                "oos_block_win": b["win_rate_pct"],
                "oos_block_pf": b["profit_factor"],
                "oos_keep_sum": metrics(oos[~m_oos])["sum_pnl_pct"],
            })
    uni = pd.DataFrame(rows)
    log("\n[단변량 상위 — IS 차단군 평균이 가장 나쁜 20]")
    top = uni.sort_values("is_block_mean").head(20)
    log(top.to_string(index=False))
    log("\n[IS에서 고른 것이 OOS에서도 나쁜가 — IS 상위 20의 OOS 평균]")
    log(f"  IS block mean 평균 {top.is_block_mean.mean():.3f} / OOS block mean 평균 {top.oos_block_mean.mean():.3f} "
        f"(OOS 전체 평균 {metrics(oos)['avg_pnl_pct']:+.4f})")
    # 부호 일치율
    both = uni[(uni.is_block_mean < 0) & (uni.oos_block_mean < 0)]
    log(f"  IS·OOS 모두 음수인 규칙 {len(both)}/{len(uni)}")

    uni.to_csv(os.path.join(WS, "research", "p100", "univariate_20261128.csv"), index=False)

    # ---------------- 사전 지정 후보 게이트 (경제적 의미 기준)
    candidates = {
        "G1_BTC60_low": ("btc_ret_60m", "low", -0.3),
        "G2_BTC240_low": ("btc_ret_240m", "low", -0.5),
        "G3_breadth60_low": ("breadth_60m", "low", 0.40),
        "G4_breadth240_low": ("breadth_240m", "low", 0.45),
        "G5_BTCvol60_high": ("btc_vol_60m", "high", 0.10),
        "G6_BTCdd24_low": ("btc_dd_24h", "low", -2.0),
        "G7_BTCma360_low": ("btc_ma360_gap", "low", -0.5),
        "G8_mktmed240_low": ("mkt_med_240m", "low", -1.0),
        "G9_act_high": ("act_ratio_60m", "high", 1.5),
        "G10_entries60_high": ("entries_60m", "high", 8),
    }
    out = {"meta": {}, "candidates": [], "univariate": rows[:0]}
    log("\n[사전 지정 후보 게이트 — IS/OOS 동시 평가]")
    for name, (feat, d, thr) in candidates.items():
        m_is = isd[feat] <= thr if d == "low" else isd[feat] >= thr
        m_oos = oos[feat] <= thr if d == "low" else oos[feat] >= thr
        bl_is, kp_is = isd[m_is], isd[~m_is]
        bl_oos, kp_oos = oos[m_oos], oos[~m_oos]
        if len(bl_is) < 20 or len(bl_oos) < 20:
            continue
        base_oos = metrics(oos)
        keep_m = metrics(kp_oos)
        ci = boot_diff(oos, ~m_oos)
        rec = {
            "gate": name, "feature": feat, "dir": d, "thr": thr,
            "is": {"block_n": len(bl_is), "block_mean_pnl": round(bl_is.pnl_pct.mean(), 4),
                   "block_sum": round(bl_is.pnl_pct.sum(), 3),
                   "keep_n": len(kp_is), "keep_mean_pnl": round(kp_is.pnl_pct.mean(), 4),
                   "keep_sum": round(kp_is.pnl_pct.sum(), 3), "block_rate": round(len(bl_is) / len(isd), 4)},
            "oos": {"block_n": len(bl_oos), "block_rate": round(len(bl_oos) / len(oos), 4),
                    "block_sum": round(bl_oos.pnl_pct.sum(), 3),
                    "block_mean_pnl": round(bl_oos.pnl_pct.mean(), 4),
                    "block_win_rate": round(100 * (bl_oos.pnl_pct > 0).mean(), 2),
                    "keep": keep_m,
                    "delta_avg_pnl": round(keep_m["avg_pnl_pct"] - base_oos["avg_pnl_pct"], 5),
                    "delta_sum_pnl": round(keep_m["sum_pnl_pct"] - base_oos["sum_pnl_pct"], 3),
                    "delta_pf": (round(keep_m["profit_factor"] - base_oos["profit_factor"], 4)
                                 if keep_m["profit_factor"] and base_oos["profit_factor"] else None),
                    "delta_mdd_cum": round(keep_m["mdd_cum_pctp"] - base_oos["mdd_cum_pctp"], 3),
                    "diff_ci": ci},
        }
        out["candidates"].append(rec)
        log(f"  {name:20s} thr={thr:>7} | IS 차단 {len(bl_is):4d}건 평균 {bl_is.pnl_pct.mean():+.4f}% "
            f"| OOS 차단 {len(bl_oos):4d}건({100*len(bl_oos)/len(oos):.0f}%) 평균 {bl_oos.pnl_pct.mean():+.4f}% "
            f"→ 잔존 {keep_m['n']}건 평균 {keep_m['avg_pnl_pct']:+.4f}% (전체 {base_oos['avg_pnl_pct']:+.4f}%) "
            f"Δ{rec['oos']['delta_avg_pnl']:+.4f}pp CI{ci} PF {base_oos['profit_factor']}→{keep_m['profit_factor']}")

    # ---------------- IS 최적화 규칙 → OOS 1회 적용 (과최적화 진단용)
    log("\n[IS 그리드 탐색: IS 평균 순손익 최대 → OOS 적용]")
    best = None
    for feat in FEATURES:
        d = MAXDIR[feat]
        for q in range(20, 81, 5):
            thr, m_is, m_oos = univariate(isd, oos, feat, d, q)
            kp = isd[~m_is]
            if len(kp) < len(isd) * 0.5:
                continue
            sc = kp.pnl_pct.mean()
            if best is None or sc > best["is_keep_mean"]:
                best = {"feature": feat, "dir": d, "q": q, "thr": thr,
                        "is_keep_mean": float(sc), "is_keep_n": int(len(kp))}
    feat, d, thr = best["feature"], best["dir"], best["thr"]
    m_is = isd[feat] <= thr if d == "low" else isd[feat] >= thr
    m_oos = oos[feat] <= thr if d == "low" else oos[feat] >= thr
    kp_is, kp_oos = isd[~m_is], oos[~m_oos]
    best["oos_keep"] = metrics(kp_oos)
    best["oos_base"] = metrics(oos)
    best["oos_delta_avg"] = round(kp_oos.pnl_pct.mean() - oos.pnl_pct.mean(), 5)
    best["oos_diff_ci"] = boot_diff(oos, ~m_oos)
    best["oos_block_n"] = int(m_oos.sum())
    best["oos_block_mean"] = round(oos[m_oos].pnl_pct.mean(), 4)
    log(f"  IS 최적: {feat} {d} thr={thr:.4f} (q{best['q']}) IS 잔존 {best['is_keep_n']}건 "
        f"{best['is_keep_mean']:+.4f}% → OOS 잔존 {best['oos_keep']['n']}건 "
        f"{best['oos_keep']['avg_pnl_pct']:+.4f}% (Δ{best['oos_delta_avg']:+.4f}pp, CI{best['oos_diff_ci']})")
    out["is_best"] = best

    # ---------------- 트랙별 (GEN3 / ZVOL) 대표 후보 적용
    log("\n[트랙별 대표 후보]")
    per_track = []
    for name in ("G1_BTC60_low", "G3_breadth60_low", "G6_BTCdd24_low"):
        feat, d, thr = candidates[name]
        for tr in ("UPBIT_GEN3", "UP_ZVOL_GATE"):
            g = oos[oos.track == tr]
            if len(g) < 20:
                continue
            m = g[feat] <= thr if d == "low" else g[feat] >= thr
            per_track.append({"gate": name, "track": tr, "n": len(g), "blocked": int(m.sum()),
                              "base_mean": round(g.pnl_pct.mean(), 4),
                              "keep_mean": round(g[~m].pnl_pct.mean(), 4) if (~m).sum() else None,
                              "block_mean": round(g[m].pnl_pct.mean(), 4) if m.sum() else None})
            log("  ", per_track[-1])
    out["per_track"] = per_track
    out["meta"] = {
        "generated_at": pd.Timestamp.now(tz="Asia/Seoul").strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "source_ledger": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_{gen2,gen3,zvol}.json + forward_trades_closed_archive.jsonl",
        "bars": "archive/upbit_1m_hist_pre20261121_*.db (11-09~11-20 23:59 KST) + upbit_1m.replica.db (11-21~)",
        "split": SPLIT, "n_total": int(len(df)), "n_is": int(len(isd)), "n_oos": int(len(oos)),
        "causality": "진입분 t 의 t-1분까지 완료된 봉만 사용(shift 1분), 룩어헤드 없음",
        "boundary": {"live_orders": 0, "live_enabled": False, "promotions": 0,
                     "external_notifications": 0, "db_mode": "ro", "operational_files_modified": []},
    }
    out["base"] = {"all": metrics(df), "is": metrics(isd), "oos": metrics(oos),
                   "by_track": {t: metrics(g) for t, g in df.groupby("track")},
                   "by_day": [{"day": d, "n": int(len(g)), "mean": round(g.pnl_pct.mean(), 4),
                               "sum": round(g.pnl_pct.sum(), 3),
                               "btc60": round(g.btc_ret_60m.mean(), 3),
                               "breadth60": round(g.breadth_60m.mean(), 3)}
                              for d, g in df.groupby("day")]}
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    with open(os.path.join(WS, "research", "p100", "p100_console.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(LOG))
    log("\nsaved", OUT)


if __name__ == "__main__":
    main()
