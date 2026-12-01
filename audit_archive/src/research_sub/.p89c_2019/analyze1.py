#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 20:19 감사 증분 — 1,401건 지표 + 구간(오전 회복/중간 손실/저녁 회복) 시장방향·갭 분해.

읽기 전용: research/.p89c_2019/ro/ 사본 + upbit_1m.replica.db(mode=ro).
"""
from __future__ import annotations
import json, os
from datetime import datetime, timedelta, timezone
import numpy as np
import pandas as pd
import sqlite3

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p89c_2019")
KST = timezone(timedelta(hours=9))
CUT_1401 = 1398
CUT_LIVE = 10**9
BASE_DAY = "2026-11-26"

SEGMENTS = {
    "S1_오전회복(~11:00)": (None, "2026-11-26 11:00:00"),
    "S2_중간손실(11:00~17:15)": ("2026-11-26 11:00:00", "2026-11-26 17:15:00"),
    "S3_저녁회복(17:15~)": ("2026-11-26 17:15:00", None),
}


def stats_block(sub: pd.DataFrame) -> dict:
    n = len(sub)
    if n == 0:
        return {"n": 0}
    p = sub.pnl_pct.astype(float)
    wins = p > 0
    gp = float(p[wins].sum())
    gl = float(-p[~wins].sum())
    mfe = pd.to_numeric(sub.mfe_pct, errors="coerce")
    mae = pd.to_numeric(sub.mae_pct, errors="coerce")
    gap = pd.to_numeric(sub.gap_pct, errors="coerce")
    out = {
        "n": int(n), "wins": int(wins.sum()), "losses": int((~wins).sum()),
        "win_rate_pct": round(100 * wins.mean(), 2),
        "mean_pct": round(float(p.mean()), 4),
        "median_pct": round(float(p.median()), 4),
        "sum_pct": round(float(p.sum()), 3),
        "sd_pct": round(float(p.std(ddof=1)), 3) if n > 1 else None,
        "avg_win_pct": round(float(p[wins].mean()), 3) if wins.any() else None,
        "avg_loss_pct": round(float(p[~wins].mean()), 3) if (~wins).any() else None,
        "payoff_ratio": round(float(p[wins].mean() / abs(p[~wins].mean())), 3) if wins.any() and (~wins).any() else None,
        "gross_profit_pct": round(gp, 3), "gross_loss_pct": round(gl, 3),
        "profit_factor": round(gp / gl, 3) if gl > 0 else None,
        "max_win_pct": round(float(p.max()), 3), "max_loss_pct": round(float(p.min()), 3),
        "mfe_mean_pct": round(float(mfe.mean()), 3) if mfe.notna().any() else None,
        "mae_mean_pct": round(float(mae.mean()), 3) if mae.notna().any() else None,
        "mfe_ge2_pct": round(100 * float((mfe >= 2).mean()), 1) if mfe.notna().any() else None,
        "mfe_measured_n": int(mfe.notna().sum()),
        "gap_mean_pct": round(float(gap.mean()), 3) if gap.notna().any() else None,
        "gap_median_pct": round(float(gap.median()), 3) if gap.notna().any() else None,
        "gap_gt_02_share_pct": round(100 * float((gap > 0.2).mean()), 1) if gap.notna().any() else None,
        "gap_le_0_share_pct": round(100 * float((gap <= 0).mean()), 1) if gap.notna().any() else None,
        "exit_reasons": sub.exit_reason.value_counts().to_dict() if "exit_reason" in sub else {},
    }
    return out


def loss_contribution(sub: pd.DataFrame, total_gross_loss: float, total_net: float) -> dict:
    p = sub.pnl_pct.astype(float)
    gl = float(-p[p < 0].sum())
    wins = p > 0
    return {
        "gross_loss_pct": round(gl, 3),
        "share_of_total_gross_loss_pct": round(100 * gl / total_gross_loss, 1) if total_gross_loss else None,
        "sum_pct": round(float(p.sum()), 3),
        "share_of_total_net_pct": round(100 * float(p.sum()) / total_net, 1) if total_net else None,
        "gross_profit_pct": round(float(p[wins].sum()), 3),
        "share_of_total_gross_profit_pct": None,  # filled later
    }


def main():
    df = pd.read_pickle(os.path.join(OUT, "trades.pkl"))
    df["exit_kst"] = pd.to_datetime(df.exit_kst)
    df["entry_kst"] = pd.to_datetime(df.entry_kst)
    df["day"] = df.exit_kst.dt.strftime("%Y-%m-%d")

    res = {"meta": {
        "title": "89차 20:19 감사 증분 — 1,401건 지표 · 구간 시장방향/갭 분해 · 제외 민감도",
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "directive": "research/directives/gpt_89th_2019_increment_20261126.md (#19045, 20:23 KST)",
        "basis": "GEN3 ID≤01398(1,322) + ZVOL(79) = 1,401 / exit 기준 컷오프 아님, ID 기준",
        "cost_model_pct": 0.1999,
        "mode": "읽기 전용",
    }}

    base = df[((df.book == "GEN3") & (df.num <= CUT_1401)) | (df.book == "ZVOL")].copy()
    g3 = base[base.book == "GEN3"]
    zv = base[base.book == "ZVOL"]
    live = df[(df.book == "GEN3") & (df.num > CUT_1401)]

    tgl = float(-g3.pnl_pct[g3.pnl_pct < 0].sum() - zv.pnl_pct[zv.pnl_pct < 0].sum())
    tnet = float(base.pnl_pct.sum())
    tgp = float(base.pnl_pct[base.pnl_pct > 0].sum())

    blocks = {"GEN3": stats_block(g3), "ZVOL": stats_block(zv), "combined": stats_block(base),
              "GEN2": {"n": 0, "note": "신호 0건(규칙 미발화) — 청산 원장 없음"}}
    for k in ("GEN3", "ZVOL", "combined"):
        src = g3 if k == "GEN3" else (zv if k == "ZVOL" else base)
        lc = loss_contribution(src, tgl, tnet)
        gp = float(src.pnl_pct[src.pnl_pct > 0].sum())
        lc["share_of_total_gross_profit_pct"] = round(100 * gp / tgp, 1) if tgp else None
        blocks[k].update(lc)
    res["p1_1401_metrics"] = {
        "n_total": int(len(base)), "n_GEN3": int(len(g3)), "n_ZVOL": int(len(zv)),
        "wins_total": int(base.win.sum()),
        "sum_pct_total": round(tnet, 3),
        "blocks": blocks,
        "vs_1390_basis": {
            "n_1390": 1390, "n_1401": 1401, "added": 11,
            "added_ids": g3[g3.num.between(1388, 1398)].id.tolist(),
            "added_stats": stats_block(g3[g3.num.between(1388, 1398)]),
            "delta_wins": int(base.win.sum() - g3[g3.num.between(1388, 1398)].win.sum() - (605 - 46)),
            "note": "1,390 기준(GPT 19:14 표기) 승 600 · 합 -85.768(17:45 스냅숏) 대비. 추가 11건은 승 5 · 합 +13.329",
        },
    }

    # ── 1,390 기준(GEN3≤1387+ZVOL) 재계산: 추가 11건 순효과 ──
    b1390 = df[((df.book == "GEN3") & (df.num <= 1387)) | (df.book == "ZVOL")]
    s1390 = stats_block(b1390)
    s1401 = stats_block(base)
    res["p1_1401_metrics"]["vs_1390_basis"] = {
        "n_1390": int(len(b1390)), "stats_1390": s1390,
        "n_1401": int(len(base)), "stats_1401": s1401,
        "delta": {
            "n": int(len(base) - len(b1390)),
            "wins": int(base.win.sum() - b1390.win.sum()),
            "sum_pct": round(float(base.pnl_pct.sum() - b1390.pnl_pct.sum()), 3),
            "win_rate_pp": round(s1401["win_rate_pct"] - s1390["win_rate_pct"], 2),
            "mean_pp": round(s1401["mean_pct"] - s1390["mean_pct"], 4),
            "pf": round((s1401["profit_factor"] or 0) - (s1390["profit_factor"] or 0), 3),
        },
        "added_ids": g3[g3.num.between(1388, 1398)][["id", "symbol", "exit_ts", "pnl_pct", "gap_pct"]].round(3).to_dict("records"),
    }

    # ── 제외 민감도 (1,401) ──
    p = base.pnl_pct.astype(float)
    top_sorted = base.assign(pp=p).sort_values("pp", ascending=False)

    def excl(ids=None, k=None):
        sub = base[~base.id.isin(ids)] if ids else base
        if k:
            sub = sub[~sub.id.isin(top_sorted.head(k).id)]
        return stats_block(sub)
    res["p1_exclusion"] = {
        "baseline": stats_block(base),
        "excl_EGLD_01392": excl(ids=["UPBIT_GEN3-01392"]),
        "excl_top1": excl(k=1), "excl_top3": excl(k=3), "excl_top5": excl(k=5),
        "excl_top10": excl(k=10),
        "top10_winners": top_sorted.head(10)[["id", "symbol", "exit_ts", "pnl_pct", "gap_pct", "mfe_pct", "exit_reason"]].round(3).to_dict("records"),
        "EGLD": base[base.id == "UPBIT_GEN3-01392"][["id", "symbol", "entry_ts", "exit_ts", "pnl_pct", "gap_pct", "mfe_pct", "mae_pct", "ret60", "turnover60"]].round(3).to_dict("records"),
    }

    # 공통 특징 유지 여부: 구간별 특징(갭 분포·MFE·보유)을 제외 후에도 재계산
    def featureset(sub):
        return {
            "n": int(len(sub)), "win_rate_pct": round(100 * float((sub.pnl_pct > 0).mean()), 2),
            "mean_pct": round(float(sub.pnl_pct.mean()), 4),
            "gap_median_pct": round(float(sub.gap_pct.median()), 3),
            "gap_le_0_share_pct": round(100 * float((sub.gap_pct <= 0).mean()), 1),
            "gap_gt_02_share_pct": round(100 * float((sub.gap_pct > 0.2).mean()), 1),
            "mfe_median_pct": round(float(pd.to_numeric(sub.mfe_pct, errors="coerce").median()), 3),
            "mfe_ge2_pct": round(100 * float((pd.to_numeric(sub.mfe_pct, errors="coerce") >= 2).mean()), 1),
            "mae_median_pct": round(float(pd.to_numeric(sub.mae_pct, errors="coerce").median()), 3),
        }
    variants = {"base": base,
                "excl_EGLD": base[base.id != "UPBIT_GEN3-01392"],
                "excl_top3": base[~base.id.isin(top_sorted.head(3).id)],
                "excl_top5": base[~base.id.isin(top_sorted.head(5).id)]}
    res["p1_exclusion"]["common_features"] = {k: featureset(v) for k, v in variants.items()}

    # ────── 구간 분해: 오전 회복 / 중간 손실 / 저녁 회복 ──────
    con = sqlite3.connect(f"file:{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db?mode=ro", uri=True)
    cd = pd.read_sql("select market, ts_utc, close, trade_price from candles_1m where ts_utc >= '2026-11-25T18:00:00'", con)
    con.close()
    cd["epoch"] = pd.to_datetime(cd.ts_utc).astype("datetime64[s]").astype("int64")
    close = cd.pivot_table(index="epoch", columns="market", values="close", aggfunc="last")
    turn = cd.pivot_table(index="epoch", columns="market", values="trade_price", aggfunc="sum")
    close = close.sort_index()
    turn = turn.sort_index().fillna(0)
    ep_index = close.index.values
    # 시장 방향: 동시간대 전종목 동일가중 수익률(%), BTC, 대장주(직전 60분 거래대금 1위)
    turn60 = turn.rolling(60, min_periods=10).sum()

    def window_returns(e0, e1):
        i0 = np.searchsorted(ep_index, e0, side="right") - 1
        i1 = np.searchsorted(ep_index, e1, side="right") - 1
        if i0 < 0 or i1 < 0 or i1 <= i0:
            return None
        c0 = close.iloc[i0]
        c1 = close.iloc[i1]
        r = (c1 / c0 - 1) * 100
        r = r.replace([np.inf, -np.inf], np.nan).dropna()
        r = r[np.isfinite(r)]
        if len(r) == 0:
            return None
        btc = r.get("KRW-BTC")
        # 대장주: 진입 직전 분의 60분 거래대금 1위
        lead = None
        try:
            row = turn60.iloc[min(i0, len(turn60) - 1)]
            lead_sym = row.idxmax()
            lead = r.get(lead_sym)
            lead_sym_name = lead_sym
        except Exception:
            lead_sym_name = None
        return {"mkt_median": float(r.median()), "mkt_mean": float(r.mean()),
                "mkt_p25": float(r.quantile(.25)), "mkt_p75": float(r.quantile(.75)),
                "n_sym": int(len(r)), "btc": float(btc) if btc is not None and np.isfinite(btc) else None,
                "leader": float(lead) if lead is not None and np.isfinite(lead) else None,
                "leader_sym": lead_sym_name,
                "lead_gap": float(lead - r.median()) if lead is not None and np.isfinite(lead) else None}

    today = df[(df.book == "GEN3") & (df.day == BASE_DAY)].copy()
    today["e0"] = pd.to_numeric(today.entry_epoch, errors="coerce")
    today["e1"] = pd.to_numeric(today.exit_epoch, errors="coerce")
    wr = []
    for _, r in today.iterrows():
        w = window_returns(r.e0, r.e1) if pd.notna(r.e0) and pd.notna(r.e1) else None
        wr.append(w or {})
    wdf = pd.DataFrame(wr, index=today.index)
    today = pd.concat([today, wdf], axis=1)
    today["alpha_vs_mkt"] = today.pnl_pct - today.mkt_median
    today["alpha_vs_btc"] = today.pnl_pct - today.btc
    today["hold_min"] = (today.e1 - today.e0) / 60
    today.to_pickle(os.path.join(OUT, "today_with_market.pkl"))

    seg_out = {}
    seg_assignment = {}
    for name, (a, b) in SEGMENTS.items():
        m = pd.Series(True, index=today.index)
        if a:
            m &= today.exit_kst >= pd.Timestamp(a, tz=KST)
        if b:
            m &= today.exit_kst < pd.Timestamp(b, tz=KST)
        sub = today[m]
        seg_assignment[name] = sub.id.tolist()
        s = stats_block(sub)
        s.update({
            "ids_first_last": [sub.id.iloc[0], sub.id.iloc[-1]] if len(sub) else None,
            "mkt_median_mean_pct": round(float(sub.mkt_median.mean()), 3) if sub.mkt_median.notna().any() else None,
            "mkt_mean_mean_pct": round(float(sub.mkt_mean.mean()), 3) if sub.mkt_mean.notna().any() else None,
            "btc_mean_pct": round(float(sub.btc.mean()), 3) if sub.btc.notna().any() else None,
            "leader_mean_pct": round(float(sub.leader.mean()), 3) if sub.leader.notna().any() else None,
            "leader_minus_mkt_pp": round(float((sub.leader - sub.mkt_median).mean()), 3) if sub.leader.notna().any() else None,
            "alpha_vs_mkt_mean_pct": round(float(sub.alpha_vs_mkt.mean()), 4),
            "alpha_vs_btc_mean_pct": round(float(sub.alpha_vs_btc.mean()), 4),
            "alpha_vs_mkt_win_share_pct": round(100 * float((sub.alpha_vs_mkt > 0).mean()), 1),
            "hold_median_min": round(float(sub.hold_min.median()), 1),
            "entry_hour_hist": sub.entry_kst.dt.strftime("%H").value_counts().sort_index().to_dict(),
        })
        seg_out[name] = s
    res["p2_segments_1126"] = {
        "definitions": {k: {"from": v[0], "to": v[1]} for k, v in SEGMENTS.items()},
        "basis": "2026-11-26 GEN3 청산 (1,401 기준 내). 구간 경계는 당일 누적곡선 실측: 10:00~11:00 고점(+45.8) → 17:15 저점(-38.8) → 이후 회복.",
        "segments": seg_out,
        "market_source": "upbit_1m.replica.db 동시간대 전 KRW 종목 동일가중 클로즈-투-클로즈(진입봉~청산봉) · 대장주=진입 직전 60분 거래대금 1위 종목",
    }

    # 갭 매칭 비교: 갭 구간별로 3개 구간의 알파 비교
    def gap_bucket(g):
        if pd.isna(g):
            return "NA"
        if g <= 0:
            return "gap≤0"
        if g <= 0.2:
            return "0<gap≤0.2"
        return "gap>0.2"
    today["gap_bucket"] = today.gap_pct.map(gap_bucket)
    matched = {}
    for gb, sub in today.groupby("gap_bucket"):
        row = {}
        for name in SEGMENTS:
            m = sub.exit_kst if False else None
            s = sub[sub.id.isin(seg_assignment[name])]
            if len(s) == 0:
                row[name] = {"n": 0}
                continue
            row[name] = {"n": int(len(s)), "mean_pct": round(float(s.pnl_pct.mean()), 4),
                         "win_rate_pct": round(100 * float((s.pnl_pct > 0).mean()), 1),
                         "mkt_median_mean_pct": round(float(s.mkt_median.mean()), 3) if s.mkt_median.notna().any() else None,
                         "alpha_vs_mkt_mean_pct": round(float(s.alpha_vs_mkt.mean()), 4)}
        matched[gb] = row
    res["p2_segments_1126"]["gap_matched"] = matched

    # 분해: 구간 건당 손익 = 시장(동일가중) + 대장주 프리미엄 대비 + 진입갭/지연 + 잔차
    decomp = {}
    for name in SEGMENTS:
        s = today[today.id.isin(seg_assignment[name])]
        if not len(s):
            continue
        decomp[name] = {
            "n": int(len(s)),
            "mean_pnl_pct": round(float(s.pnl_pct.mean()), 4),
            "part_market_equalweight_pct": round(float(s.mkt_median.mean()), 4),
            "part_leader_premium_pct": round(float((s.leader - s.mkt_median).mean()), 4),
            "part_residual_alpha_pct": round(float(s.alpha_vs_mkt.mean()), 4),
            "check_sum_pct": round(float(s.mkt_median.mean() + s.alpha_vs_mkt.mean()), 4),
            "note": "손익 = 시장 동일가중 수익 + (전략 - 시장) 알파. 대장주 프리미엄은 시장 방향의 대체 척도(참고). 비용 0.1999%는 이미 pnl에 포함.",
        }
    res["p2_segments_1126"]["decomposition"] = decomp

    # 연장(현재 원장 20:25까지): 저녁 회복이 1,401 기준 밖에 있어 별도 표기
    today_all = df[(df.book == "GEN3") & (df.day == BASE_DAY)]
    res["p2_segments_1126"]["extended_to_2025"] = {
        "n_all_today_GEN3": int(len(today_all)),
        "wins": int(today_all.win.sum()),
        "sum_pct": round(float(today_all.pnl_pct.sum()), 3),
        "outside_1401_basis": {
            "n": int(len(live[live.day == BASE_DAY])), "wins": int(live[live.day == BASE_DAY].win.sum()),
            "sum_pct": round(float(live[live.day == BASE_DAY].pnl_pct.sum()), 3),
            "ids": live[live.day == BASE_DAY][["id", "symbol", "pnl_pct", "gap_pct"]].round(3).to_dict("records"),
            "note": "01399~01418. SKY +21.539(01405)·CYBER +6.198(01401) 등 저녁 회복의 본체가 이 구간에 있고 1,401 기준(≤01398)에는 들어오지 않는다.",
        },
    }

    # 블록 부트스트랩 CI (일 단위 블록) — 1,401 기준
    rng = np.random.default_rng(20261126)
    days = sorted(base.day.unique())
    by_day = {d: base[base.day == d].pnl_pct.values for d in days}
    boots = []
    for _ in range(4000):
        pick = rng.choice(days, size=len(days), replace=True)
        vals = np.concatenate([by_day[d] for d in pick])
        boots.append(vals.mean())
    boots = np.array(boots)
    res["p1_1401_metrics"]["ci95_day_block_mean_pct"] = [round(float(np.quantile(boots, .025)), 4),
                                                          round(float(np.quantile(boots, .975)), 4)]
    res["p1_1401_metrics"]["day_block_n"] = len(days)

    json.dump(res, open(os.path.join(OUT, "analysis_part1.json"), "w"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: res[k] for k in ("p1_1401_metrics",)}, ensure_ascii=False, indent=1)[:6000])


if __name__ == "__main__":
    main()
