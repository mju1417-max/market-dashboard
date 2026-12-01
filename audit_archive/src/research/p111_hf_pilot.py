#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P111 파일럿 — 15초 호가 변화량이 +3%/+5% 급등 직전에 실제로 갈라 주는가 (측정만, 0원).

하는 일
  1) `upbit_ob_hf.db` 전체 구간(2026-11-29 06:22~)에서 P108 표본 원장의 표본과 **판단 시각 J**
     (= bar_ts + 60 + delay_s, 엔진과 동일 정의)로 asof 결합한다(J 이후 스냅숏 사용 0).
  2) HF 피처 16개 각각의 단변량 판별력: AUC(부트스트랩 95% CI + 순열검정 p), 사건/대조 평균,
     문턱 5종의 정밀도 lift, 그리고 엔진 규칙(일 10건 FIFO·종목 30분 쿨다운)으로 고른 체결의
     **비용 차감 손익**(net_pct).
  3) 시간 분할(앞 75% / 뒤 25%)로 dev·OOS 를 나눠 같은 값을 다시 낸다(하루짜리 세션이라
     일 블록 부트스트랩은 불가 — 그 한계를 숨기지 않고 표본 부트스트랩으로 대체한다).
  4) **증분 기여**: 현재 운영 watch 후보 C3(`dist_high60 ≤ −1.20% & ret60 ≥ +1.02% & ret15 ≥ +1.21%`,
     P110)에 HF 조건을 하나 더 붙였을 때 정밀도·손익·건수가 어떻게 바뀌는지 같은 표본에서 비교한다.
  5) 결론은 만들지 않는다 — 표본 부족·단일 세션·듀티사이클 17% 의 한계를 그대로 적는다.

실행: python3 research/p111_hf_pilot.py [--json-out 경로]
모든 DB 는 mode=ro. 쓰기는 JSON 1개뿐.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import p108_hf_orderbook_feed as HFF  # noqa: E402
import p108_engine as E               # noqa: E402

P108_DB = (WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "p108_engine.db")
HF_DB = HFF.HF_DB
C3 = [("dist_high60", "<=", -0.0120), ("ret60", ">=", 0.0102), ("ret15", ">=", 0.0121)]
BOOT = 2000
SEED = 111


def kst(ts):
    return datetime.fromtimestamp(int(ts), timezone(timedelta(hours=9))).strftime("%m-%d %H:%M:%S")


# ─────────────────────────────────────────────── 표본 적재(+HF asof 결합)
def load_panel():
    con = sqlite3.connect(f"file:{P108_DB}?mode=ro", uri=True, timeout=10)
    cols = ["symbol", "bar_ts", "delay_s", "day_i", "tod", "entry_ts", "spread_bp", "cost_pct",
            "gross_pct", "net_pct", "hold_pct", "fwd_max", "lab3", "lab5", "lead_min"]
    cols += [f"f{i}" for i in range(18)]
    q = "select " + ",".join(cols) + " from p108_samples where bar_ts >= ?"
    frame0, meta = HFF.load_hf_frame(lookback_s=None, db=HF_DB)
    lo = int(frame0.ts.min()) if frame0 is not None else 0
    # 라벨 60분이 확정된 표본만 hf_ts 가 채워져 있다(엔진과 같은 규칙).
    df = pd.read_sql_query(q, con, params=(lo - 60,))
    con.close()
    if df.empty:
        return df, None, lo
    judge = (df.bar_ts.values.astype(np.int64) + 60
             + np.round(df.delay_s.fillna(0).values).astype(np.int64))
    idx = HFF.HFIndex(frame0)
    n = len(df)
    X = np.full((n, len(HFF.FHF)), np.nan)
    S = np.zeros(n, dtype=np.int64)
    L = np.full(n, np.nan)
    df = df.reset_index(drop=True)
    for mk, g in df.groupby("symbol", sort=False):
        ix = g.index.values
        x, s, l = idx.asof(mk, judge[ix])
        X[ix] = x
        S[ix] = s
        L[ix] = l
    df = pd.concat([df, pd.DataFrame(X, columns=HFF.FHF, index=df.index)], axis=1)
    df["hf_ts"] = S
    df["hf_lag_s"] = L
    df["judge"] = judge
    df = df[df.hf_ts > 0].copy()
    return df.sort_values(["bar_ts", "symbol"]).reset_index(drop=True), frame0, lo


# ─────────────────────────────────────────────── 통계 도구
def auc_ci(x, y, B=BOOT, seed=SEED):
    x = np.asarray(x, dtype=float)
    y = np.asarray(y, dtype=np.int8)
    ok = np.isfinite(x)
    x, y = x[ok], y[ok]
    n1 = int(y.sum())
    n0 = len(y) - n1
    if n1 < 10 or n0 < 10:
        return None, None, None, len(y), n1
    a = E._auc(x, y)
    rng = np.random.default_rng(seed)
    boots = []
    for _ in range(B):
        p = rng.integers(0, len(y), len(y))
        yy = y[p]
        if 0 < yy.sum() < len(yy):
            v = E._auc(x[p], yy)
            if v is not None:
                boots.append(v)
    lo, hi = (float(np.percentile(boots, 2.5)), float(np.percentile(boots, 97.5))) if len(boots) > 100 else (None, None)
    perm = []
    for _ in range(B):
        v = E._auc(x, rng.permutation(y))
        if v is not None:
            perm.append(v)
    pv = float((np.abs(np.array(perm) - 0.5) >= abs(a - 0.5)).mean()) if perm else None
    return round(a, 4), (round(lo, 4) if lo is not None else None), (round(hi, 4) if hi is not None else None), len(y), n1


def fifo_metrics(df, mask, label="net_pct", hold="hold_pct"):
    """엔진과 동일한 선택 규칙(일 10건 FIFO · 종목 30분 쿨다운)으로 체결을 고르고 손익 통계."""
    idx = np.flatnonzero(mask)
    if len(idx) == 0:
        return dict(n_sig=0, n_sel=0)
    sym_u, sym_i = np.unique(df.symbol.values, return_inverse=True)
    day = df.day_i.values.astype(np.int64)
    ts = df.bar_ts.values.astype(np.int64)
    sel = E._fifo(idx, day, ts, sym_i.astype(np.int64))
    net = df[label].values.astype(float)[sel]
    holdv = df[hold].values.astype(float)[sel]
    l5 = df.lab5.values.astype(np.int8)[sel]
    l3 = df.lab3.values.astype(np.int8)[sel]
    lead = df.lead_min.values.astype(float)[sel]
    out = dict(n_sel=int(len(sel)), n_sig=int(len(idx)),
               prec5=round(float(l5.mean()), 4), prec3=round(float(l3.mean()), 4),
               net_mean=round(float(net.mean()), 4), net_med=round(float(np.median(net)), 4),
               net_win=round(float((net > 0).mean()), 4), net_sum=round(float(net.sum()), 2),
               hold_mean=round(float(holdv.mean()), 4),
               lead_med=(round(float(np.nanmedian(lead)), 1) if np.isfinite(lead).any() else None))
    lo, hi = E._block_boot(day[sel], net, B=BOOT, seed=SEED) if len(sel) > 4 else (None, None)
    out["net_ci"] = [round(lo, 4) if lo is not None else None, round(hi, 4) if hi is not None else None]
    # 건별 t-근사(참고) — 표본 부트스트랩 95%
    rng = np.random.default_rng(SEED)
    bs = [float(np.mean(net[rng.integers(0, len(net), len(net))])) for _ in range(BOOT)] if len(net) > 1 else []
    out["net_boot_ci"] = [round(float(np.percentile(bs, 2.5)), 4), round(float(np.percentile(bs, 97.5)), 4)] if len(bs) > 100 else None
    return out


def univariate(df, split=None, features=None):
    y = df.lab5.values.astype(np.int8)
    rows = []
    for f in (features or HFF.FHF):
        col = f if f in df.columns else E.FCOL.get(f, f)
        x = df[col].values.astype(float)
        a, lo, hi, n, n1 = auc_ci(x, y)
        if a is None:
            rows.append(dict(feature=f, skipped="too_few", n_obs=n, n_event=n1))
            continue
        ok = np.isfinite(x)
        me = float(x[ok & (y == 1)].mean())
        mc = float(x[ok & (y == 0)].mean())
        direction = ">=" if me >= mc else "<="
        xo = x[ok]
        yo = y[ok]
        xev = xo[yo == 1] if direction == ">=" else -xo[yo == 1]
        best = None
        sweep = []
        for q in (0.70, 0.80, 0.90):
            thr = float(np.quantile(xev, q))
            signed_all = x if direction == ">=" else -x
            seal = np.zeros(len(df), dtype=bool)
            seal[ok] = signed_all[ok] >= thr
            mm = fifo_metrics(df, seal)
            if mm.get("n_sel", 0) < 5:
                continue
            # 문욱는 **정밀도(lift)** 로 고른다 — 손익으로 고르면 '고른 자리에서의 수익'을 훔처 보는 것이다.
            oos_sel = None
            if split is not None:
                mo = seal & (df.bar_ts.values >= split)
                oos_sel = fifo_metrics(df[df.bar_ts.values >= split], mo[df.bar_ts.values >= split])
            cand = dict(q=q, thr=round(thr if direction == ">=" else -thr, 6), direction=direction,
                        purity=mm.get("prec5"),
                        **{k: v for k, v in mm.items() if k != "n_sig"},
                        oos_sel=oos_sel)
            sweep.append({k: cand[k] for k in ("q", "thr", "direction", "purity", "n_sel",
                                               "prec5", "net_mean", "net_win")})
            if best is None or (cand.get("purity") or 0) > (best.get("purity") or 0):
                best = cand
        oos = None
        if split is not None:
            m_oos = df.bar_ts.values >= split
            ao, lo2, hi2, no, n1o = auc_ci(x[m_oos], y[m_oos])
            if ao is not None:
                oos = dict(auc=ao, ci=[lo2, hi2], n_obs=no, n_event=n1o)
        rows.append(dict(feature=f, auc=a, auc_ci=[lo, hi], p_perm=None, n_obs=n, n_event=n1,
                         mean_event=round(me, 5), mean_control=round(mc, 5),
                         zero_pct=round(float((np.abs(xo) < 1e-12).mean()) * 100, 1),
                         best_thr=best, thr_sweep=sweep, oos=oos))
    rows.sort(key=lambda d: -abs((d.get("auc") or 0.5) - 0.5))
    return rows


def perm_p(x, y, B=BOOT, seed=SEED):
    x = np.asarray(x, dtype=float)
    y = np.asarray(y, dtype=np.int8)
    ok = np.isfinite(x)
    x, y = x[ok], y[ok]
    if y.sum() < 10 or (len(y) - y.sum()) < 10:
        return None
    a = E._auc(x, y)
    rng = np.random.default_rng(seed)
    cnt = 0
    for _ in range(B):
        v = E._auc(x, rng.permutation(y))
        if v is not None and abs(v - 0.5) >= abs(a - 0.5):
            cnt += 1
    return round((cnt + 1) / (B + 1), 4)


def cond_mask(df, conds):
    m = np.ones(len(df), dtype=bool)
    for name, op, thr in conds:
        col = name if name in df.columns else E.FCOL.get(name, name)
        if col not in df.columns:
            return np.zeros(len(df), dtype=bool)
        x = df[col].values.astype(float)
        m &= np.isfinite(x)
        m &= (x >= thr) if op == ">=" else (x <= thr)
    return m


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json-out", default=str(WS / "research" / "evaluation_summaries"
                                              / "p111_hf_orderbook_p108_integration_20261129.json"))
    a = ap.parse_args(argv)
    t0 = time.time()
    df, frame, hf_lo = load_panel()
    out = dict(generated_at=datetime.now(timezone(timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S"),
               engine=E.ENGINE_VERSION, feature_version=E.FEATURE_VERSION,
               hf_db=str(HF_DB), p108_db=str(P108_DB))
    if df is None or df.empty:
        out["error"] = "no_hf_samples"
        print(json.dumps(out, ensure_ascii=False))
        return 1
    # 창 분할: 앞 75% / 뒤 25%(시간순)
    ts_sorted = np.sort(df.bar_ts.values)
    split = int(np.quantile(ts_sorted, 0.75))
    dev = df[df.bar_ts.values < split]
    oos = df[df.bar_ts.values >= split]
    out["coverage"] = dict(
        hf_db_first_snap=hf_lo, hf_db_last_snap=int(frame.ts.max()) if frame is not None else None,
        hf_rows=int(len(frame)) if frame is not None else 0,
        hf_markets=int(frame.market.nunique()) if frame is not None else 0,
        samples_hf=int(len(df)), samples_dev=int(len(dev)), samples_oos=int(len(oos)),
        markets=int(df.symbol.nunique()), market_list=sorted(df.symbol.unique().tolist())[:20],
        window=[kst(df.bar_ts.min()), kst(df.bar_ts.max())],
        split_at=kst(split), split_at_ts=int(split),
        events5=int(df.lab5.sum()), events3=int(df.lab3.sum()),
        base5=round(float(df.lab5.mean()), 4), base3=round(float(df.lab3.mean()), 4),
        lag_s=dict(p50=round(float(df.hf_lag_s.median()), 1),
                   p90=round(float(df.hf_lag_s.quantile(0.9)), 1),
                   p99=round(float(df.hf_lag_s.quantile(0.99)), 1),
                   max=round(float(df.hf_lag_s.max()), 1)),
        session_hours=round((float(df.bar_ts.max()) - float(df.bar_ts.min())) / 3600.0, 2),
    )
    # 단변량 — HF 16개, 그리고 같은 방법으로 1분봉 18개(동일 절차 대조군)
    uni = univariate(df, split=split)
    best = [r for r in uni if r.get("auc") is not None]
    for r in best[:6]:
        r["p_perm"] = perm_p(df[r["feature"]].values, df.lab5.values)
    out["univariate"] = uni
    uni1m = univariate(df, split=split, features=E.F1M)
    out["univariate_1m_control"] = uni1m
    b1 = [r for r in uni1m if r.get("auc") is not None]
    out["best_1m"] = b1[0] if b1 else None
    # 기준선: 모집단 기저율 + C3
    out["baselines"] = dict(
        population=dict(n=int(len(df)), prec5=round(float(df.lab5.mean()), 4),
                        prec3=round(float(df.lab3.mean()), 4),
                        net_mean=round(float(df.net_pct.mean()), 4)),
        c3=fifo_metrics(df, cond_mask(df, C3)),
        c3_oos=fifo_metrics(df[df.bar_ts.values >= split],
                             cond_mask(df[df.bar_ts.values >= split], C3)),
    )
    # 증분 기여: C3 + (상위 HF 문턱)
    inc = []
    for r in best[:8]:
        bt = r.get("best_thr")
        if not bt:
            continue
        conds = C3 + [(r["feature"], bt["direction"], bt["thr"])]
        m_all = cond_mask(df, conds)
        m_oos = cond_mask(df[df.bar_ts.values >= split], conds)
        inc.append(dict(hf_feature=r["feature"], hf_cond=[r["feature"], bt["direction"], bt["thr"]],
                        all=fifo_metrics(df, m_all),
                        oos=fifo_metrics(df[df.bar_ts.values >= split], m_oos)))
    out["c3_plus_hf"] = inc
    # HF 단독(최상위 1개) 전체·OOS
    top = best[0] if best else None
    if top and top.get("best_thr"):
        bt = top["best_thr"]
        m = cond_mask(df, [(top["feature"], bt["direction"], bt["thr"])])
        out["top_hf_only"] = dict(feature=top["feature"], cond=[top["feature"], bt["direction"], bt["thr"]],
                                  all=fifo_metrics(df, m),
                                  oos=fifo_metrics(df[df.bar_ts.values >= split],
                                                   cond_mask(df[df.bar_ts.values >= split],
                                                             [(top["feature"], bt["direction"], bt["thr"])])))
    # 라벨별(3% vs 5%) 상위 피처 판별력 — +3% 는 표본이 더 많다
    y3 = df.lab3.values.astype(np.int8)
    out["univariate_lab3"] = []
    for r in best[:8]:
        x = df[r["feature"]].values
        a3, lo3, hi3, n3, e3 = auc_ci(x, y3, B=600)
        out["univariate_lab3"].append(dict(feature=r["feature"], auc_lab3=a3, ci=[lo3, hi3],
                                           n_event3=e3))
    # 1분봉 중복 여부 — HF 가 '이미 오른 것'의 대리변수가 아닌지
    #   (a) 1분봉 피처와의 Spearman 상관, (b) ret5 <= 1%(직전 5분 상승이 작은 행)만 남겼을 때의 AUC
    probe = [r["feature"] for r in best[:3]]
    corr = {}
    for f in probe:
        corr[f] = {g: round(float(df[[f, E.FCOL[g]]].corr(method="spearman").iloc[0, 1]), 3)
                   for g in ("ret5", "ret15", "ret60", "dist_high60", "vol_ratio")}
    quiet = df[df[E.FCOL["ret5"]].values <= 0.01]
    cond_auc = {}
    for f in probe:
        aq, loq, hiq, nq, n1q = auc_ci(quiet[f].values, quiet.lab5.values, B=800)
        cond_auc[f] = dict(auc=aq, ci=[loq, hiq], n_obs=nq, n_event=n1q,
                           base5=round(float(quiet.lab5.mean()), 4) if len(quiet) else None)
    out["momentum_overlap"] = dict(spearman=corr, quiet_ret5_le_1pct=cond_auc,
                                   quiet_rows=int(len(quiet)))
    # 집중도 — 신호가 특정 종목/시간대에 몰렸는지(한 코인이 다 만든 결과면 일반화 근거가 없다)
    conc = {}
    for r in best[:3]:
        bt = r.get("best_thr") or {}
        if not bt:
            continue
        m = cond_mask(df, [(r["feature"], bt["direction"], bt["thr"])])
        sub = df[m]
        per = sub.groupby("symbol").agg(n=("lab5", "size"), ev5=("lab5", "sum"),
                                         net=("net_pct", "mean")).round(3)
        # leave-one-market-out AUC (HF 피처 단독)
        x = df[r["feature"]].values.astype(float)
        y = df.lab5.values.astype(np.int8)
        lomo = {}
        for mk in df.symbol.unique():
            keep = df.symbol.values != mk
            v = auc_ci(x[keep], y[keep], B=300)
            lomo[mk] = v[0]
        conc[r["feature"]] = dict(n_sig=int(m.sum()),
                                  markets=int(sub.symbol.nunique()),
                                  by_market=json.loads(per.to_json(orient="index")),
                                  lomo_auc={k: v for k, v in lomo.items()},
                                  lomo_range=[min(v for v in lomo.values() if v is not None),
                                              max(v for v in lomo.values() if v is not None)])
    out["concentration"] = conc
    # mid_drift 0 vs ≠0 — 결측이 아닌 '변동 없음'이 몇 %이고 사건율이 다른가
    z = {}
    for f in HFF.FHF:
        v = df[f].values.astype(float)
        ok = np.isfinite(v)
        if ok.sum() == 0:
            continue
        zero = ok & (np.abs(v) < 1e-12)
        nz = ok & ~zero
        if zero.sum() < 50 or nz.sum() < 50:
            continue
        z[f] = dict(zero_pct=round(float(zero.sum()) / ok.sum() * 100, 1),
                    base5_zero=round(float(df.lab5.values[zero].mean()), 4),
                    base5_nonzero=round(float(df.lab5.values[nz].mean()), 4))
    out["zero_vs_nonzero"] = z
    # 진증 정보성 — 1분봉 최상위 조건(dist_high60 ≤ 문턱) **안/밖**에서 HF 가 여전히 가르는가
    res1 = {}
    b1m = b1[0] if b1 else None
    if b1m and b1m.get("best_thr"):
        c1 = ("dist_high60" if b1m["feature"] == "dist_high60" else b1m["feature"],
              b1m["best_thr"]["direction"], b1m["best_thr"]["thr"])
        inside = cond_mask(df, [c1])
        for f in [r["feature"] for r in best[:3]]:
            v = df[f].values.astype(float)
            yi = df.lab5.values.astype(np.int8)
            ai = auc_ci(v[inside], yi[inside], B=800)
            ao = auc_ci(v[~inside], yi[~inside], B=800)
            res1[f] = dict(one_m_cond=list(c1), inside=dict(auc=ai[0], ci=[ai[1], ai[2]],
                                                            n_obs=ai[3], n_event=ai[4]),
                           outside=dict(auc=ao[0], ci=[ao[1], ao[2]], n_obs=ao[3], n_event=ao[4]))
    out["within_1m_condition"] = res1
    # 운영 원장 연결 상태(이번 회차 전까지 h0..h15 가 채워졌는지)
    try:
        con = sqlite3.connect(f"file:{P108_DB}?mode=ro", uri=True)
        tot = con.execute("select count(*) from p108_samples").fetchone()[0]
        cov = con.execute("select count(*) from p108_samples where hf_ts>0").fetchone()[0]
        con.close()
        out["ledger_hf"] = dict(samples_total=int(tot), samples_with_hf=int(cov))
    except Exception as exc:
        out["ledger_hf"] = dict(error=str(exc))
    out["sec"] = round(time.time() - t0, 1)
    Path(a.json_out).parent.mkdir(parents=True, exist_ok=True)
    with open(a.json_out, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    # 한 줄 요약
    line = []
    for r in best[:5]:
        bt = r.get("best_thr") or {}
        line.append(f"{r['feature']} auc={r['auc']}{r['auc_ci']} p={r.get('p_perm')}"
                    f" thr={bt.get('thr')} sel={bt.get('n_sel')} p5={bt.get('prec5')}"
                    f" net={bt.get('net_mean')}")
    print(json.dumps(dict(samples=len(df), events5=int(df.lab5.sum()), base5=out["coverage"]["base5"],
                          oos_n=int(len(oos)), top=line[:5],
                          c3=out["baselines"]["c3"], json=a.json_out), ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
