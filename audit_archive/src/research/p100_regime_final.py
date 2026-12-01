#!/usr/bin/env python3
"""P100 — 최종 게이트 후보 검증 (읽기 전용).

- 유일한 방향성 후보는 '과열 장세 진입 차단'(breadth/BTC 단기 급등 시 진입 금지).
- 강건성: 이상치(승률 극단) 민감도, 일 제거, 트랙 분리, 검증 라벨 분리, 시간군집 수
- 장세 구간별 손익 프로파일 표
"""
import json
import os

import numpy as np
import pandas as pd

WS = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV = os.path.join(WS, "research", "p100", "regime_trades_20261128.csv")
OUT = os.path.join(WS, "research", "evaluation_summaries", "p100_regime_loss_gate_20261128.json")
SPLIT = "2026-11-25T00:00:00"
LOG = []


def log(*a):
    s = " ".join(str(x) for x in a)
    print(s, flush=True)
    LOG.append(s)


def m(df, col="pnl_pct"):
    p = df[col].dropna().values
    if len(p) == 0:
        return {"n": 0}
    w, l = p[p > 0], p[p <= 0]
    cum = np.cumsum(p)
    return {"n": int(len(p)), "win": round(100 * float((p > 0).mean()), 2),
            "mean": round(float(p.mean()), 4), "sum": round(float(p.sum()), 2),
            "avg_win": round(float(w.mean()), 3) if len(w) else None,
            "avg_loss": round(float(l.mean()), 3) if len(l) else None,
            "pf": round(float(w.sum() / -l.sum()), 3) if len(l) and l.sum() < 0 else None,
            "mdd_cum": round(float(np.max(np.maximum.accumulate(cum) - cum)), 2),
            "max_win": round(float(p.max()), 2), "max_loss": round(float(p.min()), 2)}


RULES = {
    "R1_breadth60_ge0.40": lambda x: x.breadth_60m >= 0.40,
    "R2_btc60_ge0.00": lambda x: x.btc_ret_60m >= 0.0,
    "R3_breadth15_ge0.40": lambda x: x.breadth_15m >= 0.40,
    "R4_R1_or_R2": lambda x: (x.breadth_60m >= 0.40) | (x.btc_ret_60m >= 0.0),
    "R5_R1_or_breadth15_ge0.45": lambda x: (x.breadth_60m >= 0.40) | (x.breadth_15m >= 0.45),
}


def day_stats(df, rule):
    """일별: 전체/잔존/차단 평균, Δ, 차단 건수"""
    out = []
    for d, g in df.groupby("day"):
        blk = rule(g)
        kp = g[~blk]
        out.append({"day": d, "n": len(g), "blocked": int(blk.sum()),
                    "all": round(g.pnl_pct.mean(), 4),
                    "keep": round(kp.pnl_pct.mean(), 4) if len(kp) else None,
                    "block": round(g[blk].pnl_pct.mean(), 4) if blk.sum() else None,
                    "delta": round(kp.pnl_pct.mean() - g.pnl_pct.mean(), 4) if len(kp) else None,
                    "is_oos": "IS" if d < SPLIT[:10] else "OOS"})
    return out


def main():
    df = pd.read_csv(CSV)
    df = df[df.pnl_pct.notna()].copy()
    df["day"] = df.entry_ts_kst.str[:10]
    df["is_is"] = df.entry_ts_kst < SPLIT
    df["w"] = df.pnl_pct.clip(-5, 5)
    res = {}

    log("=" * 80)
    log(f"P100 최종 — {len(df)}건(IS {df.is_is.sum()}/OOS {(~df.is_is).sum()})")

    # ---- 0. 이상치 진단
    ext = df.reindex(df.pnl_pct.abs().sort_values(ascending=False).index).head(8)
    log("\n[0] 극단 손익 상위 8건")
    for _, r in ext.iterrows():
        log(f"  {r.entry_ts_kst} {r.symbol:14s} {r.track:12s} pnl {r.pnl_pct:+7.2f}% "
            f"br60 {r.breadth_60m:.2f} btc60 {r.btc_ret_60m:+.2f}% exit {r.exit_reason}")
    res["extremes"] = ext[["entry_ts_kst", "symbol", "track", "pnl_pct", "breadth_60m",
                           "btc_ret_60m", "exit_reason"]].to_dict("records")

    # ---- 1. 규칙별 요약 (전체/IS/OOS) + winsor
    log("\n[1] 규칙별 (전체 / IS / OOS) — winsor ±5% 병기")
    summ = {}
    for name, f in RULES.items():
        blk = f(df)
        r = {"block_rate": round(float(blk.mean()), 3)}
        for tag, sub in (("all", df), ("is", df[df.is_is]), ("oos", df[~df.is_is])):
            b = f(sub)
            kp = sub[~b]
            r[tag] = {"all": m(sub), "keep": m(kp), "block": m(sub[b]),
                      "keep_winsor": m(kp, "w"), "all_winsor": m(sub, "w"),
                      "blocked_gain": round(float(sub[b].pnl_pct[sub[b].pnl_pct > 0].sum()), 2),
                      "blocked_loss": round(float(sub[b].pnl_pct[sub[b].pnl_pct <= 0].sum()), 2),
                      "delta_mean": round(kp.pnl_pct.mean() - sub.pnl_pct.mean(), 4) if len(kp) else None}
        summ[name] = r
        a, o = r["is"], r["oos"]
        log(f"  {name:26s} 차단율 {r['block_rate']*100:4.0f}% | "
            f"IS {a['all']['mean']:+.4f}→{a['keep']['mean']:+.4f} (Δ{a['delta_mean']:+.4f}) PF {a['all']['pf']}→{a['keep']['pf']} | "
            f"OOS {o['all']['mean']:+.4f}→{o['keep']['mean']:+.4f} (Δ{o['delta_mean']:+.4f}) PF {o['all']['pf']}→{o['keep']['pf']} "
            f"| OOS winsor {o['all_winsor']['mean']:+.4f}→{o['keep_winsor']['mean']:+.4f} "
            f"| 막은손실 {o['blocked_loss']} 놓친수익 +{o['blocked_gain']}")
    res["rules"] = summ

    # ---- 2. 채택 후보의 세부: R4
    for cand in ("R4_R1_or_R2", "R1_breadth60_ge0.40"):
        f = RULES[cand]
        log(f"\n[2] {cand} 세부")
        d_rows = day_stats(df, f)
        for r in d_rows:
            log(f"  {r['is_oos']} {r['day']} n={r['n']:3d} 차단 {r['blocked']:3d} all {r['all']:+.3f} "
                f"keep {r['keep']} block {r['block']} Δ{r['delta']}")
        wins = sum(1 for r in d_rows if r["delta"] is not None and r["delta"] > 0)
        log(f"  개선 일수 {wins}/{len(d_rows)}")
        # 트랙
        per_track = {}
        for tr, g in df.groupby("track"):
            b = f(g)
            per_track[tr] = {"n": len(g), "block_rate": round(float(b.mean()), 3),
                             "all": m(g), "keep": m(g[~b]), "block": m(g[b])}
        log("  트랙:", json.dumps(per_track, ensure_ascii=False))
        # 검증 라벨
        per_label = {}
        for lb, g in df.groupby(df.ledger_label.fillna("na")):
            b = f(g)
            per_label[lb] = {"n": len(g), "keep_mean": round(g[~b].pnl_pct.mean(), 4),
                             "all_mean": round(g.pnl_pct.mean(), 4)}
        log("  라벨:", json.dumps(per_label, ensure_ascii=False))
        # 시간군집: 차단 건이 몇 개의 진입 분/시간에 몰렸나
        b = f(df)
        blocked = df[b]
        kp = df[~b]
        clusters = {"blocked_minutes": blocked.entry_ts_kst.str[:16].nunique(),
                    "blocked_hours": blocked.entry_ts_kst.str[:13].nunique(),
                    "blocked_days": blocked.day.nunique(),
                    "kept_minutes": kp.entry_ts_kst.str[:16].nunique(),
                    "mean_trades_per_minute_all": round(len(df) / df.entry_ts_kst.str[:16].nunique(), 2),
                    "mean_trades_per_minute_blocked": round(len(blocked) / max(blocked.entry_ts_kst.str[:16].nunique(), 1), 2)}
        log("  군집:", json.dumps(clusters, ensure_ascii=False))
        # 일 제거 민감도 (전체 표본 기준)
        loo = []
        for d in sorted(df.day.unique()):
            sub = df[df.day != d]
            bb = f(sub)
            loo.append({"dropped": d, "delta": round(sub[~bb].pnl_pct.mean() - sub.pnl_pct.mean(), 4)})
        log("  일 제거 Δ:", ", ".join(f"{x['dropped'][-5:]}:{x['delta']:+.4f}" for x in loo))
        res.setdefault("detail", {})[cand] = {"per_day": d_rows, "improved_days": wins,
                                              "days": len(d_rows), "per_track": per_track,
                                              "per_label": per_label, "clusters": clusters,
                                              "leave_one_day_out": loo}

    # ---- 3. 장세 구간별 손익 프로파일 (전체 표본, 5분위)
    log("\n[3] 장세 5분위별 손익 프로파일 (전체)")
    prof = {}
    for feat in ("breadth_60m", "btc_ret_60m", "breadth_15m", "btc_ret_240m", "btc_vol_60m",
                 "disp_60m", "act_ratio_60m", "btc_dd_24h"):
        try:
            q = pd.qcut(df[feat], 5, duplicates="drop")
        except Exception:
            continue
        g = df.groupby(q, observed=True)
        rows = []
        for iv, sub in g:
            rows.append({"bucket": f"{iv.left:.3f}~{iv.right:.3f}", "n": len(sub),
                         "mean": round(sub.pnl_pct.mean(), 4), "sum": round(sub.pnl_pct.sum(), 2),
                         "win": round(100 * float((sub.pnl_pct > 0).mean()), 1),
                         "pf": m(sub)["pf"],
                         "loss_share": round(100 * float(sub.pnl_pct[sub.pnl_pct <= 0].sum() /
                                                         df.pnl_pct[df.pnl_pct <= 0].sum()), 1)})
        prof[feat] = rows
        log(f"  {feat:14s} " + " | ".join(f"{r['bucket']} n{r['n']} {r['mean']:+.3f} pf{r['pf']}" for r in rows))
    res["profile_5q"] = prof

    # ---- 4. 요약 판정
    r4 = summ["R4_R1_or_R2"]
    log("\n[4] 판정 재료")
    log(f"  R4 OOS: 차단 {r4['oos']['block']['n']}건 평균 {r4['oos']['block']['mean']:+.4f}% "
        f"(승률 {r4['oos']['block']['win']}%, PF {r4['oos']['block']['pf']})")
    log(f"       잔존 {r4['oos']['keep']['n']}건 {r4['oos']['keep']['mean']:+.4f}% vs 전체 {r4['oos']['all']['mean']:+.4f}%")
    log(f"       누적 {r4['oos']['all']['sum']:+.1f}% → {r4['oos']['keep']['sum']:+.1f}% "
        f"(막은 손실 {r4['oos']['blocked_loss']} / 놓친 수익 +{r4['oos']['blocked_gain']})")
    log(f"       MDD(누적) {r4['oos']['all']['mdd_cum']} → {r4['oos']['keep']['mdd_cum']}")
    res["verdict_inputs"] = {"r4_oos": r4}

    # 기존 JSON(1·2차 산출)에 병합
    with open(OUT, encoding="utf-8") as f:
        base = json.load(f)
    base["final"] = res
    base["meta"]["final_at"] = pd.Timestamp.now(tz="Asia/Seoul").strftime("%Y-%m-%dT%H:%M:%S+09:00")
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(base, f, ensure_ascii=False, indent=1)
    with open(os.path.join(WS, "research", "p100", "final_console.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(LOG))
    log("saved", OUT)


if __name__ == "__main__":
    main()
