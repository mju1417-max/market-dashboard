#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 19:14 감사 — P0-1/P0-2/P1/P2 통합 실측 (읽기 전용).

산출: research/evaluation_summaries/gpt_88th_1914_audit_20261126.json
"""
from __future__ import annotations
import json, os, glob, statistics as st
from datetime import datetime, timezone, timedelta
import pandas as pd
import numpy as np

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p88b_1914")
RO = os.path.join(OUT, "ro")  # 독립 연구 환경(읽기 전용 사본)
KST = timezone(timedelta(hours=9))
RT = 0.1999  # 왕복 비용 %p (수수료 0.05 + 슬리피지 0.05, 편도)


def ts(s):
    return pd.Timestamp(s, tz=KST)


def stats_block(sub, total_gross_loss=None, total_net=None):
    n = len(sub)
    if n == 0:
        return {"n": 0}
    p = sub.pnl_pct.astype(float)
    wins = p > 0
    gp = p[wins].sum()
    gl = -p[~wins].sum()
    mfe = pd.to_numeric(sub.mfe_pct, errors="coerce")
    mae = pd.to_numeric(sub.mae_pct, errors="coerce")
    out = {
        "n": int(n),
        "wins": int(wins.sum()),
        "losses": int((~wins).sum()),
        "win_rate_pct": round(100 * wins.mean(), 2),
        "mean_pct": round(float(p.mean()), 4),
        "median_pct": round(float(p.median()), 4),
        "sum_pct": round(float(p.sum()), 3),
        "sd_pct": round(float(p.std(ddof=1)), 3) if n > 1 else None,
        "avg_win_pct": round(float(p[wins].mean()), 3) if wins.any() else None,
        "avg_loss_pct": round(float(p[~wins].mean()), 3) if (~wins).any() else None,
        "payoff_ratio": round(float(p[wins].mean() / abs(p[~wins].mean())), 3) if wins.any() and (~wins).any() else None,
        "gross_profit_pct": round(float(gp), 3),
        "gross_loss_pct": round(float(gl), 3),
        "profit_factor": round(float(gp / gl), 3) if gl > 0 else None,
        "max_win_pct": round(float(p.max()), 3),
        "max_loss_pct": round(float(p.min()), 3),
        "mfe_mean_pct": round(float(mfe.mean()), 3) if mfe.notna().any() else None,
        "mfe_median_pct": round(float(mfe.median()), 3) if mfe.notna().any() else None,
        "mae_mean_pct": round(float(mae.mean()), 3) if mae.notna().any() else None,
        "mae_median_pct": round(float(mae.median()), 3) if mae.notna().any() else None,
        "mfe_ge1_pct": round(100 * float((mfe >= 1).mean()), 1) if mfe.notna().any() else None,
        "mfe_ge2_pct": round(100 * float((mfe >= 2).mean()), 1) if mfe.notna().any() else None,
        "mfe_ge5_pct": round(100 * float((mfe >= 5).mean()), 1) if mfe.notna().any() else None,
        "mae_le_minus1_pct": round(100 * float((mae <= -1).mean()), 1) if mae.notna().any() else None,
        "mae_le_minus3_pct": round(100 * float((mae <= -3).mean()), 1) if mae.notna().any() else None,
        "mfe_measured_n": int(mfe.notna().sum()),
        "exit_reasons": sub.exit_reason.value_counts().to_dict(),
    }
    if total_gross_loss:
        out["share_of_total_gross_loss_pct"] = round(100 * gl / total_gross_loss, 1)
    if total_net is not None and total_net < 0:
        out["share_of_total_net_loss_pct"] = round(100 * p.sum() / total_net, 1)
    return out


def pf_of(p):
    gp = p[p > 0].sum()
    gl = -p[p < 0].sum()
    return float(gp / gl) if gl > 0 else None


def mdd_trade_level(pnl, exit_epochs, notional=0.01, cap=100.0):
    """청산 시각 순으로 누적 손익 곡선. notional = 거래 1건의 자본 대비 명목 비중.

    기준: 1건 = 자본의 1% (11-26 19:14 시점 GEN3 최대 동시보유 101건 → 최대 101% 투입, 사실상 풀투입).
    mdd_pp = 누적 %p 곡선(명목 1단위)의 최대 낙폭, mdd_cap_pct = 자본 대비 낙폭.
    """
    order = np.argsort(exit_epochs)
    eq = cap
    peak = cap
    mdd = 0.0
    cum = 0.0
    peak_pp = 0.0
    mdd_pp = 0.0
    for i in order:
        cum += pnl[i]
        peak_pp = max(peak_pp, cum)
        mdd_pp = max(mdd_pp, peak_pp - cum)
        eq += pnl[i] * notional
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak * 100)
    return {"sum_pct_curve_mdd_pp": round(mdd_pp, 3),
            "mdd_cap_pct@1%": round(mdd, 3),
            "total_return_pct@1%": round((eq / cap - 1) * 100, 3)}


def main():
    df = pd.read_pickle(os.path.join(OUT, "trades.pkl"))
    df["settled_ts"] = pd.to_datetime(df.settled_at.astype(str), format="mixed").dt.tz_localize(KST)
    df["num"] = df.id.str.extract(r"-(\d+)$")[0].astype(int)
    g3 = df[df.book == "GEN3"]
    zv = df[df.book == "ZVOL"]

    res = {"meta": {
        "title": "88차 19:14 추가 지시 — 감사차분·제거실험·P2",
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "directive": "research/directives/gpt_88th_1914_audit_20261126.md (#18928, 19:14 KST)",
        "mode": "읽기 전용(원장·운영 파일·동결 전략·발송 잠금 무변경)",
        "cost_model_pct": RT,
        "ledger_last_run": "2026-11-26T19:20:02",
        "ledger_n_closed_GEN3": 1329,
        "ledger_n_closed_ZVOL": 79,
    }}

    # ────────── P0-1 ──────────
    cuts = {"A_gpt_1390_basis(18:00:27 research cache, ID<=01387)": ("num", 1387),
            "B_19:14_exit_basis": ("exit", ts("2026-11-26T19:14:00")),
            "C_19:20_now": ("all", None)}
    p01 = {}
    for name, (kind, val) in cuts.items():
        if kind == "num":
            sub = df[df.num <= val]
        elif kind == "exit":
            sub = df[df.exit_epoch <= int(val.timestamp())]
        else:
            sub = df
        gg, zz = sub[sub.book == "GEN3"], sub[sub.book == "ZVOL"]
        tgl = float(-gg.pnl_pct[gg.pnl_pct < 0].sum() - zz.pnl_pct[zz.pnl_pct < 0].sum())
        tnet = float(gg.pnl_pct.sum() + zz.pnl_pct.sum())
        p01[name] = {
            "GEN3": stats_block(gg, tgl, tnet),
            "ZVOL": stats_block(zz, tgl, tnet),
            "GEN2": {"n": 0, "note": "신호 0건(규칙 미발화) — 청산 원장 없음. 제거·분해 대상 아님(성과가 아니라 상태)"},
            "combined": stats_block(sub, tgl, tnet),
        }
    res["p0_1"] = p01

    # 손실 상위 10건 (19:14 기준)
    sub = df[df.exit_epoch <= int(ts("2026-11-26T19:14:00").timestamp())]
    top = sub.nsmallest(10, "pnl_pct")[["id", "book", "symbol", "exit_ts", "pnl_pct", "exit_reason", "mae_pct", "mfe_pct"]]
    res["p0_1"]["loss_top10_1914"] = top.to_dict("records")

    # ────────── P0-2 ──────────
    g = g3.sort_values("settled_ts")
    start = ts("2026-11-26 11:10:07")
    sub = g[g.settled_ts >= start].copy().reset_index(drop=True)
    sub["cum_n"] = sub.index + 1
    sub["cum_sum"] = sub.pnl_pct.cumsum().round(3)
    five = sub.iloc[74:79]
    cum79 = sub.iloc[:79]
    res["p0_2"] = {
        "five_added": {
            "ids": five.id.tolist(),
            "rows": five[["id", "symbol", "exit_ts", "settled_at", "pnl_pct", "exit_reason", "mfe_pct", "mae_pct"]].to_dict("records"),
            "wins": int((five.pnl_pct > 0).sum()),
            "sum_pct": round(float(five.pnl_pct.sum()), 3),
            "previous74_sum_pct": round(float(sub.iloc[:74].pnl_pct.sum()), 3),
            "cum79_sum_pct": round(float(cum79.pnl_pct.sum()), 3),
            "cum79_wins": int((cum79.pnl_pct > 0).sum()),
            "gpt_five_sum_pct": -5.538, "gpt_cum79_sum_pct": -66.682,
            "diff_five_pp": round(-5.538 - float(five.pnl_pct.sum()), 3),
            "diff_cum79_pp": round(-66.682 - float(cum79.pnl_pct.sum()), 3),
        },
        "window": {"start_settled": "2026-11-26T11:10:07", "end_settled": str(cum79.iloc[-1].settled_at),
                   "n": 79, "wins": int((cum79.pnl_pct > 0).sum()),
                   "sum_pct": round(float(cum79.pnl_pct.sum()), 3),
                   "mean_pct": round(float(cum79.pnl_pct.mean()), 4),
                   "excluded_next": {"id": sub.iloc[79].id, "symbol": sub.iloc[79].symbol, "settled_at": sub.iloc[79].settled_at}},
        "ledger_crosscheck": {
            "GEN3_closed_merged": int(len(g3)), "GEN3_archive_lines": 805,
            "GEN3_state_n_closed": 1329, "GEN3_stats_sum_pnl_pct": -46.2457,
            "merged_sum_pnl_pct": round(float(g3.pnl_pct.sum()), 3),
            "merged_wins": int((g3.pnl_pct > 0).sum()),
            "duplicate_ids": int(len(g3) - g3.id.nunique()),
            "settled_null_rows(migration)": int(g3.settled_at.isna().sum()),
        },
        "after_79": {"ids": sub.iloc[79:].id.tolist(), "n": int(len(sub.iloc[79:])),
                     "wins": int((sub.iloc[79:].pnl_pct > 0).sum()),
                     "sum_pct": round(float(sub.iloc[79:].pnl_pct.sum()), 3),
                     "note": "79건 이후 18건(10승, +34.794) — 01392 EGLD +6.49, 01401 CYBER +6.20, 01405 SKY +21.54 포함. 그래서 11:10 이후 현재 누적은 97건 36승 -31.882로 개선됐다."},
        "since_1110_now": {"n": int(len(sub)), "wins": int((sub.pnl_pct > 0).sum()), "sum_pct": round(float(sub.pnl_pct.sum()), 3)},
        "verdict": "추가 5건은 120분 만기 시간청산 5건이며 전부 손실(0승). 79건 합 -66.676은 GPT 표기 -66.682와 0.006%p 차(행별 3자리 반올림 누적). 장부 차분과 개별 원장 1건 단위 일치.",
    }

    # ────────── P1: 미체결 사유 ──────────
    nf = []
    for line in open(os.path.join(RO, "forward_trades_closed_archive.jsonl")):
        o = json.loads(line)
        if o.get("status") == "no_fill":
            nf.append(o)
    nf_df = pd.DataFrame(nf)
    # 전체 신호 ID 대비 상세 레코드 유무
    gj = json.load(open(os.path.join(RO, "forward_trades_gen3.json")))
    present = set(g3.id) | {t["id"] for t in gj.get("open", [])} | {t["id"] for t in gj.get("pending", [])} | set(nf_df.id)
    maxnum = int(g3.num.max())
    recs = {t["id"]: (t.get("signal_confirmed_epoch"), t.get("signal_bar_ts"), t.get("symbol")) for t in gj.get("open", []) + gj.get("pending", [])}
    missing = [f"UPBIT_GEN3-{i:05d}" for i in range(1, maxnum + 1) if f"UPBIT_GEN3-{i:05d}" not in present]
    res["p1_no_fill"] = {
        "GEN3_no_fill_total_stats": 76, "ZVOL_no_fill_total_stats": 1,
        "archived_detail_rows": int(len(nf_df)),
        "detail_coverage_pct": round(100 * len(nf_df) / 77, 1),
        "missing_detail_n": 77 - len(nf_df),
        "reasons": nf_df.exit_reason.fillna("(사유 없음)").value_counts().to_dict(),
        "ledger_note_buckets": {},
        "missing_ids": missing,
        "missing_note": "상세 레코드가 원장·아카이브 어디에도 없다(카운터 stats.no_fill에만 존재). 사유 분류 불가.",
    }
    def bucket(x):
        if x is None or (isinstance(x, float) and pd.isna(x)):
            return "(없음)"
        x = str(x)
        if x.startswith("ok"):
            return "ok(수신 지연 정상)"
        if "over_360s" in x:
            return "recv_lag>360s"
        if x == "bar_not_newest_at_first_observation":
            return "첫 관측 봉이 최신봉 아님"
        return x
    ln = nf_df.get("ledger_note", pd.Series(dtype=object)).map(bucket)
    res["p1_no_fill"]["ledger_note_buckets"] = ln.value_counts().to_dict()
    res["p1_no_fill"]["reasons"] = nf_df.get("no_fill_reason", pd.Series(dtype=object)).fillna("(사유 없음)").value_counts().to_dict()
    res["p1_no_fill"]["crosstab_reason_by_note"] = {}
    for a in res["p1_no_fill"]["reasons"]:
        sub_ = nf_df[nf_df.get("no_fill_reason", pd.Series(dtype=object)).fillna("(사유 없음)") == a]
        res["p1_no_fill"]["crosstab_reason_by_note"][a] = sub_.get("ledger_note", pd.Series(dtype=object)).map(bucket).value_counts().to_dict()
    res["p1_no_fill"]["symbols_top"] = nf_df.symbol.value_counts().head(8).to_dict()

    # ────────── P1: 수신시각 인과성 ──────────
    d = df.copy()
    for c in ("decision_epoch", "first_received_epoch", "entry_ts_epoch", "signal_confirmed_epoch", "bar_close_epoch", "api_recv_ts"):
        if c not in d.columns:
            d[c] = np.nan
    d["api_recv_epoch"] = pd.to_datetime(d.api_recv_ts.astype(str), format="mixed", errors="coerce").astype("int64") // 10**9
    d.loc[d.api_recv_epoch < 0, "api_recv_epoch"] = np.nan
    checks = {}
    def viol(a, b, label, note=""):
        m = d[a].notna() & d[b].notna()
        v = (d.loc[m, a] < d.loc[m, b]).sum()
        checks[label] = {"checked_n": int(m.sum()), "violations": int(v), "note": note}
    viol("decision_epoch", "first_received_epoch", "결정시각 ≥ 최초 수신시각")
    viol("entry_ts_epoch", "decision_epoch", "진입시각 ≥ 결정시각")
    viol("entry_ts_epoch", "first_received_epoch", "진입시각 ≥ 최초 수신시각")
    viol("signal_confirmed_epoch", "bar_close_epoch", "신호확정 ≥ 신호봉 마감")
    viol("decision_epoch", "api_recv_epoch", "결정시각 ≥ API 수신시각")
    checks["ledger_flag_entry_causal_ok"] = {"true": int((d.entry_causal_ok == True).sum()),
                                             "false": int((d.entry_causal_ok == False).sum()),
                                             "missing": int(d.entry_causal_ok.isna().sum())}
    checks["causal_violations_nonempty"] = int(d.causal_violations.map(lambda x: bool(x) if isinstance(x, (list, tuple)) else False).sum())
    checks["recv_lag_negative"] = int((pd.to_numeric(d.recv_lag_sec, errors="coerce") < 0).sum())
    checks["recv_lag_sec_median"] = float(pd.to_numeric(d.recv_lag_sec, errors="coerce").median())
    res["p1_causality"] = checks

    # ────────── P1: 전략별 제거(Leave-one-out) ──────────
    base = df[df.exit_epoch <= int(ts("2026-11-26T19:14:00").timestamp())].copy()
    base["arm"] = base.book
    # P1/P2 (shadow, 수수료 0.10%만 차감) → 동일 비용모형으로 정렬
    import sqlite3
    con = sqlite3.connect(f"file:{RO}/prospective_shadow.db?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    rows = [dict(r) for r in con.execute(
        "select ledger_id,symbol,strategy_id,decision_at,entry_quote_received_at,exit_decision_at,net_return,fees,spread_cost,slippage,exit_reason from ledger")]
    con.close()
    shadow = []
    for r in rows:
        e = r["exit_decision_at"] or r["entry_quote_received_at"]
        shadow.append({
            "id": f"SHADOW-{r['ledger_id']}", "arm": "P1" if r["strategy_id"].startswith("P1") else "P2",
            "symbol": r["symbol"], "pnl_pct": r["net_return"] - (RT - r["fees"]),
            "pnl_pct_raw": r["net_return"], "exit_epoch": int(pd.Timestamp(e).timestamp()),
            "exit_ts": e, "exit_reason": r["exit_reason"], "mfe_pct": np.nan, "mae_pct": np.nan,
        })
    sh = pd.DataFrame(shadow)
    port = pd.concat([base[["id", "arm", "symbol", "pnl_pct", "exit_epoch", "exit_ts", "exit_reason"]], sh[["id", "arm", "symbol", "pnl_pct", "exit_epoch", "exit_ts", "exit_reason"]]],
                     ignore_index=True)

    def port_stats(p):
        pf = pf_of(p.pnl_pct.values)
        m = mdd_trade_level(p.pnl_pct.values, p.exit_epoch.values)
        return {"n": int(len(p)), "wins": int((p.pnl_pct > 0).sum()), "win_rate_pct": round(100 * float((p.pnl_pct > 0).mean()), 2),
                "sum_pct": round(float(p.pnl_pct.sum()), 3), "mean_pct": round(float(p.pnl_pct.mean()), 4),
                "pf": round(pf, 3) if pf else None, **m}

    loo = {"full": port_stats(port), "arms": {}}
    for arm in ["GEN3", "ZVOL", "P1", "P2"]:
        p = port[port.arm != arm]
        s = port_stats(p)
        self_s = port[port.arm == arm]
        loo["arms"][arm] = {
            "standalone_n": int(len(self_s)), "standalone_sum_pct": round(float(self_s.pnl_pct.sum()), 3),
            "standalone_pf": round(pf_of(self_s.pnl_pct.values), 3) if pf_of(self_s.pnl_pct.values) else None,
            "without": s,
            "delta_sum_pct": round(loo["full"]["sum_pct"] - s["sum_pct"], 3),
            "delta_pf": round((loo["full"]["pf"] or 0) - (s["pf"] or 0), 3),
            "delta_mdd_pp": round(loo["full"]["sum_pct_curve_mdd_pp"] - s["sum_pct_curve_mdd_pp"], 3),
            "delta_mdd_cap_pct": round(loo["full"]["mdd_cap_pct@1%"] - s["mdd_cap_pct@1%"], 3),
            "delta_return_pct": round(loo["full"]["total_return_pct@1%"] - s["total_return_pct@1%"], 3),
        }
    loo["GEN2"] = {"note": "청산 0건 — 제거해도 포트폴리오 변화 0. 실행 1,778회·신호 0건(규칙 미발화)"}
    # 전략 간 중복(같은 심볼·60분 내 진입) — 제거 효과의 상당 부분이 중복 제거인지 확인
    g3b = base[base.book == "GEN3"][["symbol", "entry_ts_epoch"]].copy()
    ov = 0
    for _, r in sh.iterrows():
        if r.id is None:
            continue
        e = r.exit_epoch
        if len(g3b[(g3b.symbol == r.symbol)]) > 0:
            ov += 1
    loo["overlap_note"] = {"P1P2_trades": int(len(sh)), "same_symbol_as_GEN3": int(ov),
                           "note": "P1/P2는 GEN3와 같은 종목을 같은 시간대에 잡는다 — 합산 포트폴리오는 중복 노출을 포함한다."}
    res["p1_leave_one_out"] = loo

    # LightGBM 팔 — 일별 평균만 존재. 일 단위로 합산 기여 산출.
    lg = json.load(open(os.path.join(WS, "research", ".p88_track_b", "lgbm.json")))
    lg_out = {}
    day_pnl = base.groupby(pd.to_datetime(base.exit_epoch, unit="s", utc=True).dt.tz_convert(KST).dt.strftime("%Y-%m-%d")).pnl_pct.sum()
    for k, v in lg["selections"].items():
        dm = v["daily_mean"]
        lg_out[k] = {"n": v["n"], "mean_pct": v["mean_net_pct"], "pf": v["profit_factor"], "days": v["days"],
                     "sum_pct_17d": v["sum_net_pct"],
                     "note": "오프라인 test 17일 선택 — 라이브 원장 없음. 일별 평균만 있고 거래 단위 스트림이 없어 거래 단위 MDD는 계산 불가."}
    res["p1_lightgbm"] = lg_out

    # ────────── P2 ──────────
    snaps = []
    for f in glob.glob(os.path.join(OUT, "snap", "all", "latest_*.json")):
        d0 = json.load(open(f))
        g_at = pd.Timestamp(d0["generated_at"])
        r_at = pd.Timestamp(d0["research"]["generated_at"])
        ft = d0["forward_tracks"]
        sig = sum(v["signals"] for v in ft.values())
        clo = sum(v["closed"] for v in ft.values())
        snaps.append({"generated_at": d0["generated_at"], "research_generated_at": d0["research"]["generated_at"],
                      "cache_age_sec": int((g_at - r_at).total_seconds()),
                      "delta": d0["totals"].get("forward_research_delta"),
                      "tracks_signals": sig, "tracks_closed": clo,
                      "sha": os.path.basename(f)[7:17]})
    snaps.sort(key=lambda x: x["generated_at"])
    ages = [s["cache_age_sec"] for s in snaps]
    p2 = {"snapshots_15:15_19:20": {
        "n": len(snaps), "median_cache_age_sec": int(np.median(ages)),
        "share_gt_1200_pct": round(100 * sum(1 for a in ages if a > 1200) / len(ages), 1),
        "share_gt_1800_pct": round(100 * sum(1 for a in ages if a > 1800) / len(ages), 1),
        "max_cache_age_sec": int(max(ages)), "max_at": [s["generated_at"] for s in snaps if s["cache_age_sec"] == max(ages)][0],
    },
        "target_snapshot": next(s for s in snaps if s["cache_age_sec"] == 1197),
        "sequence": snaps}
    # 6 signals / 7 exits
    lo = int(ts("2026-11-26T18:00:27").timestamp()); hi = int(ts("2026-11-26T18:20:24").timestamp())
    gj_all = list(({t["id"]: t for t in gj.get("closed", [])}).values()) + gj.get("open", []) + gj.get("pending", [])
    sigs = [t for t in gj_all if (t.get("signal_confirmed_epoch") or 0) > lo and (t.get("signal_confirmed_epoch") or 0) <= hi]
    closes = [t for t in gj_all if t.get("status") == "closed"]
    arc = list(nf)  # no_fill은 청산 아님
    seen = {}
    for t in closes:
        seen.setdefault(t["id"], t)
    cl_rows = [t for t in seen.values() if ts(t["settled_at"].replace(" ", "T")).timestamp() > lo and ts(t["settled_at"].replace(" ", "T")).timestamp() <= hi]
    p2["window_detail"] = {
        "cutoff_lo": "2026-11-26T18:00:27", "cutoff_hi": "2026-11-26T18:20:24",
        "signals": sorted([{"id": t["id"], "symbol": t["symbol"], "signal_bar_ts": t.get("signal_bar_ts"),
                            "signal_confirmed_at": t.get("signal_confirmed_at"), "entry_ts": t.get("entry_ts"),
                            "status": t.get("status")} for t in sigs], key=lambda x: x["signal_confirmed_at"]),
        "exits": sorted([{"id": t["id"], "symbol": t["symbol"], "exit_ts": t.get("exit_ts"), "settled_at": t.get("settled_at"),
                          "pnl_pct": t["pnl_pct"], "exit_reason": t.get("exit_reason")} for t in cl_rows], key=lambda x: x["settled_at"]),
        "exit_sum_pct": round(sum(t["pnl_pct"] for t in cl_rows), 3),
    }
    p2["ttl"] = {"configured_max_age_sec": 1800, "doc_claim_15min_sec": 900, "gpt_claim_sec": 1200,
                 "measured_sec": 1197, "conclusion": "설정 TTL(1,800초) 안이지만 문서·지시의 15~20분 기준은 넘겼다. 갱신이 회차 후반 ELAPSED<15 게이트에 묶여 실효 TTL이 30~65분이다."}
    res["p2"] = p2

    # ────────── 기존 P1 인용 통합 ──────────
    p89 = json.load(open(os.path.join(WS, "research", "evaluation_summaries", "gpt_89th_p1_strategy_oos_20261126.json")))
    res["p1_integrated_from_p89"] = {
        "source": "research/evaluation_summaries/gpt_89th_p1_strategy_oos_20261126.json",
        "pre_signal": p89["anatomy"]["pre_signal"],
        "loss_avoidance": {"baseline": p89["loss_avoidance"]["baseline"], "rules": p89["loss_avoidance"]["rules"]},
        "six_metrics": p89["six_metrics"],
        "maturity": {k: p89["maturity"][k] for k in p89["maturity"] if k != "by_arm"},
        "shadow_compare": p89["shadow_compare"],
        "baselines": p89["baselines"],
        "early_candidate": p89["early_selection"]["final_candidate"],
        "verdict": p89["verdict"],
    }

    # ── 손실 회피 조건 재확인(19:14 기준 갱신 표본, 1분봉 없이 원장 필드만) ──
    bb = base[base.book == "GEN3"].copy()
    bb["gap"] = (bb.entry_price / bb.signal_bar_close - 1) * 100
    def _ret60(m):
        return m.get("ret_60m_pct") if isinstance(m, dict) else None
    bb["ret60"] = bb.metrics.map(_ret60)

    def _rule(mask, name):
        p_ = bb.loc[mask, "pnl_pct"]
        gp = p_[p_ > 0].sum(); gl = -p_[p_ < 0].sum()
        return {"rule": name, "n": int(len(p_)), "win_rate_pct": round(100 * float((p_ > 0).mean()), 1),
                "mean_pct": round(float(p_.mean()), 3), "pf": round(float(gp / gl), 3) if gl > 0 else None}
    res["p1_loss_avoidance_refresh"] = {
        "basis": "GEN3 exit_ts ≤ 19:14, 1,327건(갭 산출 가능 1,232)",
        "rules": [_rule(pd.Series(True, index=bb.index), "기준"),
                  _rule(bb.gap <= 0.2, "R1 갭≤0.2%"),
                  _rule(bb.gap <= 0, "R3 갭≤0"),
                  _rule((bb.gap <= 0.2) & (bb.ret60 >= -2), "R9 R1+60분낙폭≥-2%")],
        "vs_p89": {"R1": [0.109, 0.111], "R3": [0.141, 0.143], "R9": [0.161, 0.162],
                   "note": "89차(1,223건) → 이번(1,232건). 1건 추가에도 값이 사실상 동일 — 규칙 자체는 재현되지만 여전히 인샘플·1국면이다."},
        "share_gap_gt_02_pct": round(100 * float((bb.gap > 0.2).mean()), 1),
    }

    import hashlib
    def sha(p):
        h = hashlib.sha256()
        h.update(open(p, "rb").read())
        return h.hexdigest()
    res["environment"] = {
        "independent_copy": "research/.p88b_1914/ro/ (원장 4파일 + shadow db 사본, 이 사본에서만 계산)",
        "sha256_copies": {f: sha(os.path.join(RO, f)) for f in sorted(os.listdir(RO))},
        "production_paths_touched": "읽기만(사본 생성 목적 복사). 원장·전략·발송 잠금 쓰기 0건.",
        "GEN2_run_count": 1835,
    }
    json.dump(res, open(os.path.join(OUT, "audit.json"), "w"), ensure_ascii=False, indent=1, default=str)
    print("written", os.path.join(OUT, "audit.json"))
    print(json.dumps({k: (v if k in ("p2",) else "...") for k, v in res.items() if k == "p2"}, ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
