#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙B — 분모 정정 3시장 성과표 재산출(제81차 지시서 3항②).

원장: 제80차 트랙C 후보 원장(`research/.p80_track_c/out/cand_*_s*_*.parquet`) B_GEN3.
코드: 제80차 트랙C 모델 코드(p80c_models/p80c_lib/p80c_core)를 **import만** 해서
      동일 규칙(p_low<0.5 저상승 필터, 폴드 분할, 비용)을 재현한다(무수정).

산출(out/denominator.json):
  · 시장별 재현 대조(제80차 models_*.json과 값 일치 여부)
  · 5개 지표: ①회피−포기÷유지 체결 ②체결당 평균 변화 ③고정 후보 전체 ④알림당 ⑤3슬롯 포트폴리오
  · 포기 수익·회피 손실 분리, 미체결 실현손익 0 반영, 실현/평가 MDD
"""
from __future__ import annotations

import glob
import json
import os
import sqlite3
import sys

import numpy as np
import polars as pl

P80 = "<WORKSPACE>/research/.p80_track_c"
sys.path.insert(0, P80)
import p80c_core as K  # noqa: E402
import p80c_lib as L  # noqa: E402
import p80c_models as M  # noqa: E402

ROOT = "<WORKSPACE>/research/.p81_track_b"
OUT = f"{ROOT}/out"
COST = L.COST
E0 = 100.0


# ─────────────────────────────────────────── 가격 경로(평가손익 MDD용)
def load_bars(market, symbols):
    """{symbol: (ts, close)} — 필요한 종목만. UP=아카이브 parquet, KR/US=sqlite(mode=ro)."""
    want = set(symbols)
    out = {}
    if market == "UP":
        for fn in sorted(os.listdir(K.C.ARCHIVE_DIR)):
            if not fn.endswith(".parquet"):
                continue
            d = pl.read_parquet(f"{K.C.ARCHIVE_DIR}/{fn}", columns=["market", "ts", "close"])
            for (mk,), g in d.group_by(["market"], maintain_order=True):
                if mk not in want or mk in out:
                    continue
                out[mk] = (g["ts"].to_numpy().astype(np.int64), g["close"].to_numpy().astype(np.float64))
            if len(out) >= len(want):
                break
        return out
    cfg = K.C.MARKETS[market]
    conn = K.C.ro(cfg["db"])
    for s in sorted(want):
        rows = conn.execute(
            f"SELECT ts_utc, close FROM candles_1m WHERE {cfg['key']}=? ORDER BY ts_utc", (s,)).fetchall()
        if not rows:
            continue
        ts = np.fromiter((K.C.parse_ts(r[0], cfg["ts_kind"]) for r in rows), dtype=np.int64, count=len(rows))
        c = np.array([r[1] for r in rows], dtype=np.float64)
        out[s] = (ts, c)
    conn.close()
    return out


def portfolio_full(trades, bars, slots=L.SLOTS, cooldown=L.COOLDOWN, e0=E0):
    """제80차 p80c_lib.portfolio와 동일한 3슬롯 회계 + 1분 평가손익 곡선(MTM).

    trades: dict(symbol, entry_ts, exit_ts, net, score, pattern)
    반환: 실현/평가 최종자본·MDD와 채움 목록(평가곡선 계산용 상세 포함)
    """
    tr = [t for t in trades if t.get("exit_ts") is not None and np.isfinite(t["exit_ts"])
          and np.isfinite(t["net"])]
    tr.sort(key=lambda t: (t["entry_ts"], -t.get("score", 0.0), t["symbol"], str(t.get("pattern", ""))))
    cash = float(e0)
    open_pos, last, fills = [], {}, []
    for t in tr:
        ent = t["entry_ts"]
        still = []
        for p in sorted(open_pos, key=lambda x: (x["exit_ts"], x["symbol"])):
            if p["exit_ts"] <= ent:
                cash += p["notional"] * (1.0 + p["net"] / 100.0)
            else:
                still.append(p)
        open_pos = still
        if t["symbol"] in last and ent - last[t["symbol"]] < cooldown:
            continue
        if len(open_pos) >= slots:
            continue
        eq_cost = cash + sum(p["notional"] for p in open_pos)
        notional = min(cash, eq_cost / slots)
        if notional <= 1e-9:
            continue
        pos = dict(symbol=t["symbol"], entry_ts=ent, exit_ts=t["exit_ts"], notional=notional,
                   net=t["net"], entry_px=t.get("entry_px"), _t=t)
        open_pos.append(pos)
        cash -= notional
        last[t["symbol"]] = ent
        fills.append(pos)
    # ── 실현 곡선
    eq = e0
    peak = e0
    mdd_real = 0.0
    for p in sorted(fills, key=lambda x: (x["exit_ts"], x["symbol"])):
        eq += p["notional"] * p["net"] / 100.0
        peak = max(peak, eq)
        mdd_real = max(mdd_real, (peak - eq) / peak * 100.0)
    # ── 평가(MTM) 곡선: 분 단위 마킹
    by_min = {}      # minute_ts → Σ notional*(px/entry-1)
    realized = {}    # minute_ts → Σ 실현손익(누적 아님, 이벤트만)
    miss = 0
    for p in fills:
        bars_s = bars.get(p["symbol"])
        if bars_s is None or p["entry_px"] in (None, 0) or not np.isfinite(p["entry_px"]):
            miss += 1
            continue
        ts, cl = bars_s
        j0 = int(np.searchsorted(ts, p["entry_ts"] - 60, side="left"))
        j1 = int(np.searchsorted(ts, p["exit_ts"] - 60, side="right"))
        if j1 <= j0:
            miss += 1
            continue
        for j in range(j0, j1):
            mk = float(cl[j])
            if not np.isfinite(mk) or mk <= 0:
                continue
            by_min[int(ts[j] + 60)] = by_min.get(int(ts[j] + 60), 0.0) + p["notional"] * (mk / p["entry_px"] - 1.0)
        realized[int(p["exit_ts"])] = realized.get(int(p["exit_ts"]), 0.0) + p["notional"] * p["net"] / 100.0
    keys = sorted(set(by_min) | set(realized))
    eqm = e0
    peakm = e0
    mdd_mtm = 0.0
    realized_cum = 0.0
    open_term = 0.0
    prev_t = None
    for t in keys:
        if t in by_min:
            open_term = by_min[t]          # 해당 분의 열린 포지션 평가손익 합(그 분 스냅샷)
        realized_cum += realized.get(t, 0.0)
        # 열린 포지션이 모두 청산된 분에는 0으로 되돌린다
        if t not in by_min:
            open_term = 0.0
        eqm = e0 + realized_cum + open_term
        peakm = max(peakm, eqm)
        mdd_mtm = max(mdd_mtm, (peakm - eqm) / peakm * 100.0)
        prev_t = t
    nets = np.array([p["net"] for p in fills], float)
    return dict(n_candidates=len(tr), n_filled=len(fills),
                mean_net=round(float(nets.mean()), 4) if nets.size else None,
                sum_net=round(float(nets.sum()), 4) if nets.size else None,
                equity_end=round(float(eq), 4), portfolio_return_pct=round(float(eq / e0 - 1) * 100, 3),
                realized_mdd_pct=round(float(mdd_real), 3),
                mtm_mdd_pct=round(float(mdd_mtm), 3),
                mtm_missing_positions=miss, mtm_points=len(keys),
                fills=[dict(symbol=p["symbol"], entry_ts=int(p["entry_ts"]), exit_ts=int(p["exit_ts"]),
                            notional=round(p["notional"], 6), net=round(p["net"], 6)) for p in fills])


def build_trades(d, bars, cost):
    ff = d.subset((d["filled"] == 1) & np.isfinite(d["x_exit_ts"]))
    out = []
    for i in range(ff.n):
        out.append(dict(symbol=str(ff["symbol"][i]), entry_ts=int(ff["x_entry_ts"][i]),
                        exit_ts=int(ff["x_exit_ts"][i]), net=float(ff["net"][i]),
                        entry_px=float(ff["x_entry_px"][i]),
                        score=float(ff["score"][i] or 0.0),   # 제80차와 동일한 NaN 보존 규칙
                        pattern="B_GEN3"))
    return out


def fmt(x, k=4):
    try:
        x = float(x)
    except (TypeError, ValueError):
        return None
    return None if not np.isfinite(x) else round(x, k)


def main():
    res = dict(generated=None, markets={}, note=None)
    import datetime
    res["generated"] = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    for market in ["UP", "KR", "US"]:
        c = COST[market]
        d = M.prep(market)
        feats = list(K.FEATS)
        days = sorted(int(x) for x in np.unique(d["day"]))
        folds = L.folds_for(market, days)
        parts = []
        for f in folds:
            tr = d.subset(np.isin(d["day"], list(f["train"])))
            te = d.subset(np.isin(d["day"], list(f["test"])))
            if tr.n < 50 or te.n < 10:
                continue
            sc = M.fit_fold(tr, te, feats, c)
            for k in ("p_low", "p_fill", "p_tp", "p_sl", "p_time", "e_net"):
                te = te.with_col("s_" + k, sc[k])
            te = te.with_col("fold", np.full(te.n, f["name"], dtype=object))
            parts.append(te)
        te = parts[0]
        for p in parts[1:]:
            te = te.cat(p)
        te_days = sorted(int(x) for x in np.unique(te["day"]))
        n_cand = te.n
        variants = {"V0_baseline": np.ones(te.n, bool), "V1_lowsurge": te["s_p_low"] < 0.5}
        # 원장과 동일한 trade 리스트 생성(전체 채움) → 포트폴리오는 변형별로 슬롯 재적용
        bars = load_bars(market, set(str(x) for x in te["symbol"].astype(str) if x is not None))
        out = dict(market=market, cost_pct=c, n_candidates_fixed=int(n_cand), n_days=len(te_days),
                   day_first=L.day_str(market, te_days[0]), day_last=L.day_str(market, te_days[-1]),
                   folds=[dict(name=f["name"], train_days=len(f["train"]), test_days=len(f["test"])) for f in folds],
                   variants={}, day_counts={})
        for dd, n in zip(*np.unique(te["day"], return_counts=True)):
            out["day_counts"][L.day_str(market, int(dd))] = int(n)
        # 후보/알림/체결/미체결/청산상태 분해(분모 사다리)
        for name, mask in variants.items():
            sub = te.subset(mask)
            filled = sub.subset(sub["filled"] == 1)
            nets = filled["net"].astype(float)
            nets = nets[np.isfinite(nets)]
            reasons = np.array([str(x) for x in sub["x_fill_reason"]], dtype=object)
            statuses = np.array([str(x) for x in sub["x_exit_status"]], dtype=object)
            exitr = np.array([str(x) for x in sub["x_exit_reason"]], dtype=object)
            n_filled = int(filled.n)
            n_v = dict(
                candidates=int(sub.n), alerts=int(sub.n), telegram_messages=0,
                filled=n_filled,
                unfilled=int(sub.n - n_filled),
                unfilled_no_confirm=int((reasons == "NO_CONFIRM").sum()),
                unfilled_no_time=int((reasons == "NO_TIME_LEFT_AFTER_CONFIRM").sum()),
                unfilled_cap=int((reasons == "CAP_EXCEEDED").sum()),
                unfilled_no_next_bar=int((reasons == "NO_NEXT_BAR").sum()),
                settled_ok=int((statuses == "OK").sum()),
                pending_not_matured=int((statuses == "NOT_MATURED").sum()),
                expired_censored=int((statuses == "CENSORED").sum()),
                missing_sparse=int((statuses == "SPARSE").sum()),
                exit_tp=int((exitr == "TP").sum()), exit_sl=int((exitr == "SL").sum()),
                exit_time=int((exitr == "TIME").sum()), exit_session=int((exitr == "SESSION_END").sum()),
                exit_ambiguous=int((exitr == "AMBIGUOUS_ORDER").sum()),
            )
            v = dict(denominators=n_v,
                     sum_net_pct=fmt(nets.sum(), 3),
                     mean_net_per_filled_pct=fmt(nets.mean()) if nets.size else None,
                     win_rate=fmt((nets > 0).mean()) if nets.size else None,
                     mean_net_per_candidate_pct=fmt(nets.sum() / max(sub.n, 1)),
                     mean_net_per_alert_pct=fmt(nets.sum() / max(sub.n, 1)))
            if name == "V1_lowsurge":
                base = te.subset(variants["V0_baseline"])
                bfill = base.subset(base["filled"] == 1)["net"].astype(float)
                bfill = bfill[np.isfinite(bfill)]
                rej = base.subset(~mask)
                rj = rej["net"].astype(float)
                rj = rj[np.isfinite(rj)]
                losses_avoided = float(-rj[rj < 0].sum())
                profits_missed = float(rj[rj > 0].sum())
                net_delta = float(-rj.sum())
                v["scorecard"] = dict(
                    kept_n=n_filled, kept_sum=fmt(nets.sum(), 3), kept_mean=fmt(nets.mean()),
                    rejected_n=int(rej.n), rejected_filled=int(np.isfinite(rj).sum()),
                    rejected_sum=fmt(rj.sum(), 3), rejected_mean=fmt(rj.mean()) if rj.size else None,
                    losses_avoided=fmt(losses_avoided, 3), profits_missed=fmt(profits_missed, 3),
                    net_delta=fmt(net_delta, 3),
                    # ① 회피−포기 ÷ 유지 체결 수
                    m1_net_delta_per_kept_fill=fmt(net_delta / max(n_filled, 1)),
                    # ② 체결당 평균 변화
                    m2_mean_delta_per_fill=fmt(nets.mean() - bfill.mean()),
                    # ③ 고정 후보 전체 기준 효과(분모 고정)
                    m3_sum_delta_pct=fmt(net_delta, 3),
                    m3_per_candidate_fixed=fmt(net_delta / max(n_cand, 1)),
                    m3_base_per_candidate=fmt(bfill.sum() / max(n_cand, 1)),
                )
            out["variants"][name] = v
        # ⑤ 3슬롯 포트폴리오(변형별)
        for name, mask in variants.items():
            sub = te.subset(mask)
            trades = build_trades(sub, bars, c)
            pf = portfolio_full(trades, bars)
            pf.pop("fills", None)
            out["variants"][name]["portfolio"] = pf
        b = out["variants"]["V0_baseline"]
        f = out["variants"]["V1_lowsurge"]
        fin = dict(
            n_candidates_fixed=int(n_cand),
            n_alerts_base=b["denominators"]["alerts"], n_alerts_filt=f["denominators"]["alerts"],
            n_fills_base=b["denominators"]["filled"], n_fills_filt=f["denominators"]["filled"],
            # ①
            m1_net_delta_per_kept_fill=f["scorecard"]["m1_net_delta_per_kept_fill"],
            m1_losses_avoided=f["scorecard"]["losses_avoided"], m1_profits_missed=f["scorecard"]["profits_missed"],
            m1_net_delta=f["scorecard"]["net_delta"],
            # ②
            m2_mean_delta_per_fill=f["scorecard"]["m2_mean_delta_per_fill"],
            m2_base_mean=b["mean_net_per_filled_pct"], m2_filt_mean=f["mean_net_per_filled_pct"],
            # ③ 고정 후보 전체
            m3_sum_delta_pct=f["scorecard"]["m3_sum_delta_pct"],
            m3_per_candidate_fixed=f["scorecard"]["m3_per_candidate_fixed"],
            m3_base_per_candidate=f["scorecard"]["m3_base_per_candidate"],
            m3_per_candidate_delta=fmt(f["scorecard"]["m3_per_candidate_fixed"] - f["scorecard"]["m3_base_per_candidate"]),
            # ④ 알림당(미체결 실현손익 0)
            m4_per_alert_base=b["mean_net_per_alert_pct"], m4_per_alert_filt=f["mean_net_per_alert_pct"],
            m4_per_alert_delta=fmt(f["mean_net_per_alert_pct"] - b["mean_net_per_alert_pct"]),
            # ⑤ 3슬롯
            m5_equity_base=b["portfolio"]["equity_end"], m5_equity_filt=f["portfolio"]["equity_end"],
            m5_pnl_capital_base=b["portfolio"]["portfolio_return_pct"],
            m5_pnl_capital_filt=f["portfolio"]["portfolio_return_pct"],
            m5_realized_mdd_base=b["portfolio"]["realized_mdd_pct"],
            m5_realized_mdd_filt=f["portfolio"]["realized_mdd_pct"],
            m5_mtm_mdd_base=b["portfolio"]["mtm_mdd_pct"], m5_mtm_mdd_filt=f["portfolio"]["mtm_mdd_pct"],
            m5_fills_base=b["portfolio"]["n_filled"], m5_fills_filt=f["portfolio"]["n_filled"],
        )
        out["five_metrics"] = fin
        # 제80차 models_*.json 대조(재현 검증)
        ref = json.load(open(f"{P80}/out/models_{market}.json"))
        rv0, rv1 = ref["variants"]["V0_baseline"], ref["variants"]["V1_lowsurge"]
        out["reproduction_check"] = {
            "n_candidates_oos": [int(n_cand), int(ref["oos"]["n"])],
            "V0_n_filled": [b["denominators"]["filled"], int(rv0["n_sel_filled"])],
            "V0_mean_filled": [b["mean_net_per_filled_pct"], rv0["mean_net_per_filled"]],
            "V1_n_filled": [f["denominators"]["filled"], int(rv1["n_sel_filled"])],
            "V1_mean_filled": [f["mean_net_per_filled_pct"], rv1["mean_net_per_filled"]],
            "V1_delta_per_kept": [f["scorecard"]["m1_net_delta_per_kept_fill"], rv1["scorecard_vs_baseline"]["delta_per_kept_candidate"]],
            "V0_realized_mdd": [b["portfolio"]["realized_mdd_pct"], rv0["portfolio"]["realized_mdd_pct"]],
            "V1_realized_mdd": [f["portfolio"]["realized_mdd_pct"], rv1["portfolio"]["realized_mdd_pct"]],
            "V0_equity": [b["portfolio"]["equity_end"], rv0["portfolio"]["equity_end"]],
            "V1_equity": [f["portfolio"]["equity_end"], rv1["portfolio"]["equity_end"]],
        }
        res["markets"][market] = out
        print(f"[{market}] candidates={n_cand} V0 fill={b['denominators']['filled']} "
              f"mean={b['mean_net_per_filled_pct']} | V1 fill={f['denominators']['filled']} "
              f"mean={f['mean_net_per_filled_pct']} ①={fin['m1_net_delta_per_kept_fill']} "
              f"②={fin['m2_mean_delta_per_fill']} ⑤eq={fin['m5_equity_base']}->{fin['m5_equity_filt']} "
              f"mtmMDD={fin['m5_mtm_mdd_base']}->{fin['m5_mtm_mdd_filt']}", flush=True)
    json.dump(res, open(f"{OUT}/denominator.json", "w"), ensure_ascii=False, indent=1, default=str)
    print("saved", f"{OUT}/denominator.json")


if __name__ == "__main__":
    main()
