#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P108 집중 연구 — 피처셋 3종 동일표본 비교 · 실측/추정 비용 · 승격 후보 재검증 · 미포착/반등실패.

2026-12-02 GPT 지시 #28584 1·4·5·6·7항과 #28582 9항을 **이미 축적된 표본**(`p108_samples`)으로
직접 답한다. 새 구조를 만들지 않고, 엔진의 평가 함수(`_mask`·`_fifo_slots`·`_metrics`·
`_block_boot`·`_episode_stats`·`census`·`_exit_labels`)를 그대로 재사용해 같은 규율을 지킨다.

읽기 전용: p108_engine.db · upbit_1m.db · upbit_micro.db · upbit_ob_hf.db (전부 mode=ro).
쓰기: `research/evaluation_summaries/p108_research_focus_20261202.json` 하나.

실행
  python3 research/p108_focus_20261202.py                 # 전체
  python3 research/p108_focus_20261202.py --sections cost # 일부만
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path("/workspace")
RES = WS / "research"
sys.path.insert(0, str(RES))
import p108_engine as E                                     # noqa: E402

KST = timezone(timedelta(hours=9))
STOR = WS / "scheduled-actions"
EDB = STOR / "🔬-자가발전-패턴-연구" / "state" / "p108_engine.db"
BARS = STOR / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
OBHF = STOR / "⚡-업비트-호가-고빈도-수집" / "state" / "upbit_ob_hf.db"
OUT = RES / "evaluation_summaries" / "p108_research_focus_20261202.json"

FIXED_COST = 0.60          # 마이크로 없을 때 엔진이 쓰는 보수적 추정 비용(%)
OLD_FIXED = 0.20           # 11-28 이전 원장 가정 비용(%)
MIN_DEV_N = 40
MIN_OOS_N = 20

SETS = {
    "m1": list(E.F1M),
    "mx": list(E.F1M) + [f for f in E.FMX_LOCAL],
    "hf": list(E.F1M) + [f for f in E.FMX_LOCAL] + list(E.FHF),
}


def ro(path):
    # immutable=1 은 WAL 에 쓰기가 진행 중인 라이브 DB 에서 "disk image is malformed" 를 낼 수 있다
    # (2026-12-02 실측). 엔진과 같이 mode=ro 만 건다.
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)


def log(msg):
    print(f"[{datetime.now(KST):%H:%M:%S}] {msg}", flush=True)


# ─────────────────────────────────────────────────────────────── 표본 적재
def load_samples(c, cache=None):
    """표본 원장을 읽는다. `cache` 가 있으면 그 파일(pickle 스냅숏)을 우선 쓴다 —

    엔진은 15분마다 표본을 적재하고 재적재 때 같은 날짜의 행을 **다시 쓴다**. 그래서 같은 스크립트를
    10분 간격으로 돌리면 오늘 날짜(OOS) 표본이 늘어 수치가 달라진다. 보고서·백데이터가 같은 값을
    가리키도록 분석 시점의 스냅숏을 얼려 두고, 지문(fingerprint)을 함께 남긴다.
    """
    cache = Path(cache) if cache else None
    if cache and cache.exists():
        df = pd.read_pickle(cache)          # parquet 엔진(pyarrow)이 없는 환경이라 pickle 을 쓴다
    else:
        df = pd.read_sql_query("select * from p108_samples where x5_gross is not null", c)
        if cache:
            cache.parent.mkdir(parents=True, exist_ok=True)
            df.to_pickle(cache)
    df = df.sort_values(["day_i", "bar_ts", "symbol"], kind="mergesort").reset_index(drop=True)
    for k, tp in E.EXITS:
        df[f"{k}_net"] = df[f"{k}_gross"].astype(float) - df["cost_pct"].astype(float)
    return df


def fingerprint(df):
    import hashlib
    key = df[["symbol", "bar_ts", "x5_gross", "cost_pct"]].sort_values(["symbol", "bar_ts"])
    h = hashlib.sha256(pd.util.hash_pandas_object(key, index=False).values.tobytes()).hexdigest()[:16]
    return dict(sha256_16=h, rows=int(len(df)), symbols=int(df.symbol.nunique()),
                max_bar_ts=int(df.bar_ts.max()), max_day=str(df.day.max()),
                sum_x5_gross=round(float(df.x5_gross.sum()), 3))


def attach_receipts(df, bars_db=BARS):
    """표본의 (종목, 판단봉)에 **원천 수신 기록이 있는가**를 붙인다.

    엔진은 수신 기록이 없는 봉에 보수적 대체값(bar_ts+150초)을 쓴다 → delay_s 가 정확히 90.0 이 된다.
    그 값만 믿지 않고 bar_receipts 를 직접 대조해 두 표식을 함께 남긴다.
    """
    lo, hi = int(df.bar_ts.min()), int(df.bar_ts.max())
    b = ro(bars_db)
    rec = pd.read_sql_query("select market, bar_ts from bar_receipts where bar_ts>=? and bar_ts<=?",
                            b, params=(lo - 60, hi + 600))
    b.close()
    rec["has_receipt"] = 1
    m = df.merge(rec.drop_duplicates(["market", "bar_ts"]), left_on=["symbol", "bar_ts"],
                 right_on=["market", "bar_ts"], how="left", suffixes=("", "_r"))
    df = df.copy()
    df["receipt"] = (m["has_receipt"].fillna(0).astype(int) == 1)
    df["fallback_delay_mark"] = np.isclose(df.delay_s.astype(float), 90.0)
    mism = int((df.receipt == False).sum())                     # noqa: E712
    df["receipt_group"] = np.where(df.receipt, "confirmed", "no_source")
    return df, dict(rows=int(len(df)), confirmed=int(df.receipt.sum()), no_source=mism,
                    delay90_mark=int(df.fallback_delay_mark.sum()),
                    delay90_without_receipt=int((df.fallback_delay_mark & ~df.receipt).sum()),
                    no_source_with_delay_neq90=int(((~df.receipt) & ~df.fallback_delay_mark).sum()))


# ─────────────────────────────────────────────────────────────── 평가 도구
class Frame:
    """engine.evaluate 와 같은 재료(정렬·마스크·FIFO·CI)를 고정 일구간으로 쓴다."""

    def __init__(self, df):
        self.df = df.reset_index(drop=True)
        self.sym, self.day, self.ts, self.order = E._prep(self.df)
        self.n = len(self.df)

    def cost(self, mode):
        if mode == "stored":
            return self.df.cost_pct.values.astype(float)
        if mode == "fixed060":
            return np.full(self.n, FIXED_COST)
        if mode == "fixed020":
            return np.full(self.n, OLD_FIXED)
        if mode == "fixed010":
            return np.full(self.n, 0.10)
        raise ValueError(mode)

    def run(self, conds, dev_days, oos_days, cost_mode="stored", spec="x5", selection="all",
            daily_budget=E.BUDGET_PER_DAY, slots=E.SLOTS):
        df, day, ts, sym = self.df, self.day, self.ts, self.sym
        gross = df[f"{spec}_gross"].values.astype(float)
        cost = self.cost(cost_mode)
        net = gross - cost
        tp = dict(E.EXITS)[spec]
        hit = np.where(np.isfinite(gross), (gross >= tp).astype(float), 0.0)
        m = E._mask(df, conds)
        idx = self.order[m[self.order]]
        n_sig = int(len(idx))
        if selection == "fifo":
            idx = E._fifo_slots(idx, day, ts, sym, budget=daily_budget, slots=slots)
        dev_set, oos_set = set(dev_days), set(oos_days)
        dsel = np.array([i for i in idx if int(day[i]) in dev_set], dtype=np.int64)
        osel = np.array([i for i in idx if int(day[i]) in oos_set], dtype=np.int64)
        met = E._metrics(idx, hit, net, day)
        dev = E._metrics(dsel, hit, net, day)
        oos = E._metrics(osel, hit, net, day)
        ci = E._block_boot(day[osel], net[osel]) if len(osel) >= 5 else (None, None)
        ep = (E._episode_stats(day[osel], ts[osel], sym[osel], net[osel])
              if len(osel) >= 5 else dict(n=0, mean=None, ci_lo=None, ci_hi=None, per_ep_day=None))
        base_oos = float(np.nanmean(hit[np.isin(day, list(oos_set))]))
        base_dev = float(np.nanmean(hit[np.isin(day, list(dev_set))]))
        return dict(conds=conds, spec=spec, cost_mode=cost_mode, selection=selection, n_sig=n_sig,
                    met=met, dev=dev, oos=oos, ci_lo=ci[0], ci_hi=ci[1], ep=ep,
                    base_oos=round(base_oos, 4), base_dev=round(base_dev, 4),
                    prec_edge=(round((oos["prec"] or 0) - base_oos, 4) if oos["n"] else None))


def atoms_from_census(cen, top=12, variants=3):
    atoms = []
    for x in cen[:top]:
        for v in (x.get("variants") or [x])[:variants]:
            atoms.append(dict(feature=x["feature"], op=v["direction"], thr=float(v["thr"]),
                              score=float(v.get("score") or 0), lift=float(v.get("lift") or 0)))
    atoms.sort(key=lambda d: -d["score"])
    return atoms


def candidates_from_atoms(atoms, max_pairs=400):
    seen, out = set(), []

    def put(conds):
        key = tuple(sorted(f"{c['feature']}{c['op']}{round(float(c['thr']), 10)}" for c in conds))
        if key in seen:
            return
        seen.add(key)
        out.append([dict(feature=c["feature"], op=c["op"], thr=c["thr"]) for c in conds])

    for a in atoms:
        put([a])
    n = 0
    for i in range(len(atoms)):
        for j in range(i + 1, len(atoms)):
            if atoms[i]["feature"] == atoms[j]["feature"]:
                continue
            put([atoms[i], atoms[j]])
            n += 1
            if n >= max_pairs:
                return out
    return out


def fmt_metrics(m):
    return {k: m.get(k) for k in ("n", "prec", "mean_net", "median", "win", "n_days",
                                  "n_days_pos", "per_day", "lead_med")}


def dsig(r):
    """후보 지표 요약(백데이터·보고서 공용)."""
    return dict(conds=r["conds"], n_sig=r["n_sig"], dev=fmt_metrics(r["dev"]),
                oos=fmt_metrics(r["oos"]), ci_lo=r["ci_lo"], ci_hi=r["ci_hi"],
                ep=r["ep"], base_oos=r["base_oos"], prec_edge=r["prec_edge"])


def _best_seen(ok):
    """OOS 로 고른 최고값 — 유효 추정치가 아니므로 라벨을 명시해 상한 참고로만 쓴다."""
    if not ok:
        return None
    r = max(ok, key=lambda z: z["oos"]["mean_net"] or -99)
    return dict(conds=r["conds"], dev=fmt_metrics(r["dev"]), oos=fmt_metrics(r["oos"]),
                ci_lo=r["ci_lo"], ep_ci=r["ep"]["ci_lo"],
                warning="OOS 로 고른 값 — 유효 추정치가 아니라 상한 참고용")


# ─────────────────────────────────────────────────────────────── 1. 피처셋 비교
def section_featureset(df):
    """동일 표본에서 ①분봉 ②분봉+마이크로 ③+15초호가 공식을 DEV/OOS 로 비교한다.

    동일 표본 = 15초 호가와 마이크로가 모두 붙은 행(세 피처셋이 모두 관측).
    DEV = 11-29·11-30, OOS = 12-01·12-02 — 세 셋이 **같은 행·같은 날**에 채점된다.
    후보·문턱 선택은 DEV 만 보고 하고(센서스), OOS 는 선택에 전혀 쓰지 않는다.
    통계적 힘은 전량선택(모든 신호) 정밀도·lift 로 보고, 실제 집행은 FIFO(일 10건·3슬롯)로 따로 낸다.
    """
    base = df[(df.micro_ts.notna()) & (df.hf_ts.fillna(0) > 0)].copy()
    days = sorted(int(x) for x in base.day_i.unique())
    if len(days) < 4:
        return dict(status="too_few_days", days=days)
    oos_days = days[-2:]
    dev_days = days[:-2]
    dev = base[base.day_i.isin(dev_days)]
    oos = base[base.day_i.isin(oos_days)]
    fr = Frame(base)
    out = dict(status="ok", rows=int(len(base)), symbols=int(base.symbol.nunique()),
               days=[int(x) for x in days], dev_days=[int(x) for x in dev_days],
               oos_days=[int(x) for x in oos_days],
               events=dict(dev=int(dev.lab5_120.sum()), dev_rate=round(float(dev.lab5_120.mean()), 4),
                           oos=int(oos.lab5_120.sum()), oos_rate=round(float(oos.lab5_120.mean()), 4)),
               protocol=("후보·문턱은 DEV 센서스에서만, OOS 는 채점만. 비용=표본 실측(cost_pct). "
                         "정밀도=그 규격 TP 도달률, lift=OOS 모집단 기저율 대비."),
               sets={})
    for name, feats in SETS.items():
        d = base.copy()
        drop = [f for f in (E.F1M + E.FMX + E.FHF) if f not in feats]
        for f in drop:
            d[E.FCOL[f]] = np.nan
        ddev = d[d.day_i.isin(dev_days)]
        cen = E.census(ddev, "mx", "focus", quiet=True, event_col="lab5_120")
        atoms = atoms_from_census(cen, top=12, variants=3)
        cands = candidates_from_atoms(atoms, max_pairs=300)
        res, res_fifo = [], []
        for conds in cands:
            a = fr.run(conds, dev_days, oos_days, cost_mode="stored", spec="x5", selection="all")
            b = fr.run(conds, dev_days, oos_days, cost_mode="stored", spec="x5", selection="fifo")
            res.append(a)
            res_fifo.append(b)
        ok = [r for r in res if (r["dev"]["n"] or 0) >= 200]
        okf = [r for r in res_fifo if (r["dev"]["n"] or 0) >= 10]
        # 신호 수가 비슷한(200~2,000건) 후보끼리의 비교 — 넓이 차이에서 오는 정밀도 착시를 줄인다.
        okb = [r for r in ok if (r["oos"]["n"] or 0) >= 30 and r["dev"]["n"] <= 2000]
        best_b = max(okb, key=lambda r: r["dev"]["prec"] or -1) if okb else None
        # DEV 상위 특징이 OOS 에서도 같은 방향으로 작동하는가(AUC) — 공식 선택과 무관한 지표
        auc_oos = []
        y_oos = (oos.lab5_120.fillna(0).values.astype(np.int8))
        for x in cen[:8]:
            v = oos[E.FCOL[x["feature"]]].values.astype(float)
            okm = np.isfinite(v)
            if okm.sum() < 200 or y_oos[okm].sum() < 20:
                continue
            a = E._auc(v[okm] if x["direction"] == ">=" else -v[okm], y_oos[okm])
            auc_oos.append(dict(feature=x["feature"], dev_auc=x["auc"],
                                oos_auc=(round(a, 4) if a else None),
                                oos_auc_oriented=(round(max(a, 1 - a), 4) if a else None)))
        best = max(ok, key=lambda r: r["dev"]["prec"] or -1) if ok else None
        best_net = max(ok, key=lambda r: r["dev"]["mean_net"] or -99) if ok else None
        best_f = max(okf, key=lambda r: r["dev"]["mean_net"] or -99) if okf else None
        oos_prec = np.array([r["oos"]["prec"] for r in ok if r["oos"]["prec"] is not None])
        oos_net = np.array([r["oos"]["mean_net"] for r in ok if r["oos"]["mean_net"] is not None])
        out["sets"][name] = dict(
            features=len(feats), n_cand=len(cands), n_evaluable=len(ok),
            dev_census_top=[dict(feature=x["feature"], auc=x["auc"], lift=x["lift"],
                                 thr=x["thr"], direction=x["direction"]) for x in cen[:8]],
            best_dev_precision=(dict(conds=best["conds"], dev=fmt_metrics(best["dev"]),
                                     oos=fmt_metrics(best["oos"]),
                                     dev_prec=best["dev"]["prec"], oos_prec=best["oos"]["prec"],
                                     dev_lift=round(float(best["dev"]["prec"] / max(best["base_dev"], 1e-9)), 3),
                                     oos_lift=round(float((best["oos"]["prec"] or 0) / max(best["base_oos"], 1e-9)), 3),
                                     oos_ci=best["ci_lo"], ep_ci=best["ep"]["ci_lo"])
                                  if best else None),
            best_equal_coverage=(dict(conds=best_b["conds"], dev=fmt_metrics(best_b["dev"]),
                                      oos=fmt_metrics(best_b["oos"]),
                                      dev_lift=round(float(best_b["dev"]["prec"] / max(best_b["base_dev"], 1e-9)), 3),
                                      oos_lift=round(float((best_b["oos"]["prec"] or 0) / max(best_b["base_oos"], 1e-9)), 3),
                                      oos_ci=best_b["ci_lo"], ep_ci=best_b["ep"]["ci_lo"])
                                   if best_b else None),
            best_dev_net=(dict(conds=best_net["conds"], dev=fmt_metrics(best_net["dev"]),
                               oos=fmt_metrics(best_net["oos"]), oos_ci=best_net["ci_lo"],
                               ep_ci=best_net["ep"]["ci_lo"], oos_lift=round(
                                   float((best_net["oos"]["prec"] or 0) / max(best_net["base_oos"], 1e-9)), 3))
                          if best_net else None),
            oos_best_seen=(_best_seen(ok)),
            oos_auc_top_features=auc_oos,
            best_dev_net_fifo=(dict(conds=best_f["conds"], dev=fmt_metrics(best_f["dev"]),
                                    oos=fmt_metrics(best_f["oos"]), ci_lo=best_f["ci_lo"],
                                    ep_ci=best_f["ep"]["ci_lo"])
                               if best_f else None),
            oos_precision_distribution=dict(
                n=int(len(oos_prec)),
                median=round(float(np.median(oos_prec)), 4) if len(oos_prec) else None,
                p25=round(float(np.percentile(oos_prec, 25)), 4) if len(oos_prec) else None,
                p75=round(float(np.percentile(oos_prec, 75)), 4) if len(oos_prec) else None,
                max=round(float(oos_prec.max()), 4) if len(oos_prec) else None,
                median_net=round(float(np.median(oos_net)), 4) if len(oos_net) else None,
                share_net_pos=round(float((oos_net > 0).mean()), 4) if len(oos_net) else None),
            top5_mean_oos=dict(
                by_dev_prec=dict(oos_prec=round(float(np.mean([r["oos"]["prec"] or 0
                                                              for r in sorted(ok, key=lambda z: -(z["dev"]["prec"] or -1))[:5]])), 4),
                                  oos_net=round(float(np.mean([r["oos"]["mean_net"] or 0
                                                               for r in sorted(ok, key=lambda z: -(z["dev"]["prec"] or -1))[:5]])), 4)),
                by_dev_net=dict(oos_prec=round(float(np.mean([r["oos"]["prec"] or 0
                                                             for r in sorted(ok, key=lambda z: -(z["dev"]["mean_net"] or -99))[:5]])), 4),
                                oos_net=round(float(np.mean([r["oos"]["mean_net"] or 0
                                                            for r in sorted(ok, key=lambda z: -(z["dev"]["mean_net"] or -99))[:5]])), 4))),
            top5_by_dev_prec=[dict(conds=r["conds"], dev_prec=r["dev"]["prec"], dev_n=r["dev"]["n"],
                                   oos_prec=r["oos"]["prec"], oos_n=r["oos"]["n"],
                                   oos_net=r["oos"]["mean_net"], oos_ci=r["ci_lo"])
                              for r in sorted(ok, key=lambda r: -(r["dev"]["prec"] or -1))[:5]])
        log(f"  set {name}: {len(cands)} cand, best dev prec {best['dev']['prec'] if best else None}"
            f" → oos prec {best['oos']['prec'] if best else None} lift "
            f"{(best['oos']['prec'] / max(best['base_oos'], 1e-9)) if best and best['oos']['prec'] else None}")
    # 같은 행·같은 날에 기존 승격 공식을 그대로 채점(기준선)
    out["baseline_promoted"] = []
    for conds in promotion_conds()[0]:
        r = fr.run(conds, dev_days, oos_days, cost_mode="stored", spec="x5", selection="all")
        rf = fr.run(conds, dev_days, oos_days, cost_mode="stored", spec="x5", selection="fifo")
        out["baseline_promoted"].append(dict(conds=conds, all_signal=dsig(r),
                                             fifo=dict(dev=fmt_metrics(rf["dev"]),
                                                       oos=fmt_metrics(rf["oos"]),
                                                       ci_lo=rf["ci_lo"], ep_ci=rf["ep"]["ci_lo"])))
    return out


# ─────────────────────────────────────────────────────────────── 승격 원장
def promotion_conds():
    c = ro(EDB)
    rows = c.execute("select cand_id, family, conds_json, metrics_json, promoted_at from p108_promotions"
                     " order by promoted_at").fetchall()
    holds = c.execute("select cand_id, spec, conds_json, dev_mean_net, oos_mean_net, reason"
                      " from p108_holds where status='hold_pending_oos'").fetchall()
    c.close()
    promos, metas = [], []
    for cid, fam, cj, mj, at in rows:
        m = json.loads(mj)
        promos.append(json.loads(cj))
        metas.append(dict(cand_id=cid, family=fam, promoted_at=at,
                          oos_start=m.get("oos_start"), oos_end=m.get("oos_end"),
                          spec=m.get("spec"), spec_pass=m.get("spec_pass"),
                          n_oos_days=m.get("n_oos_days"), n_sel=m.get("n_sel"),
                          mean_net=m.get("mean_net"), prec5=m.get("prec5"),
                          dev=m.get("dev"), oos=m.get("oos"), conds=json.loads(cj),
                          ep_ci_lo=m.get("ep_ci_lo"), ci_lo=m.get("ci_lo")))
    hmetas = []
    for cid, spec, cj, dm, om, reason in holds:
        hmetas.append(dict(cand_id=cid, spec=spec, conds=json.loads(cj), dev_mean_net=dm,
                           oos_mean_net=om, reason=reason))
    return promos, metas, hmetas


def section_cost(df):
    """실측 비용 vs 추정 비용 — 같은 선택·같은 표본에서 비용 기준만 바꾼 차이와,
    승격 시점 DEV/OOS 의 비용 기준 불일치(DEV=추정 0.60, OOS=실측)가 만든 착시를 분해한다."""
    _, metas, hmetas = promotion_conds()
    out = dict(status="ok", fixed_cost_pct=FIXED_COST,
               distribution=dict(
                   measured=dict(n=int((df.cost_src == "measured").sum()),
                                 mean=round(float(df.loc[df.cost_src == "measured", "cost_pct"].mean()), 4),
                                 median=round(float(df.loc[df.cost_src == "measured", "cost_pct"].median()), 4),
                                 p95=round(float(df.loc[df.cost_src == "measured", "cost_pct"].quantile(.95)), 4),
                                 max=round(float(df.loc[df.cost_src == "measured", "cost_pct"].max()), 4)),
                   fallback=dict(n=int((df.cost_src == "fallback").sum()), pct=FIXED_COST),
                   gap_vs_fixed=round(float(FIXED_COST - df.loc[df.cost_src == "measured", "cost_pct"].mean()), 4)),
               by_day=[dict(day=str(g.day.iloc[0]), rows=int(len(g)),
                            measured=int((g.cost_src == "measured").sum()),
                            measured_rate=round(float((g.cost_src == "measured").mean()), 4),
                            mean_cost=round(float(g.cost_pct.mean()), 4))
                       for _, g in df.groupby("day_i")],
               promotions=[])

    # 승격별: 원래 창(10일)을 그대로 재구성해 recorded / fixed060 / fixed020 세 기준으로 다시 낸다.
    for m in metas:
        end = int(m["oos_end"])
        days = list(range(end - 9, end + 1))
        sub = df[df.day_i.isin(days)]
        if sub.empty:
            continue
        fr = Frame(sub)
        rec = {}
        for mode in ("stored", "fixed060", "fixed020"):
            r = fr.run(m["conds"], [d for d in days if d <= end - 3], [d for d in days if d > end - 3],
                       cost_mode=mode, spec="x5", selection="fifo")
            r_all = fr.run(m["conds"], [d for d in days if d <= end - 3], [d for d in days if d > end - 3],
                           cost_mode=mode, spec="x5", selection="all")
            rec[mode] = dict(dev_mean=r["dev"]["mean_net"], dev_n=r["dev"]["n"],
                             oos_mean=r["oos"]["mean_net"], oos_n=r["oos"]["n"],
                             oos_ci=r["ci_lo"],
                             dev_cost=round(float(fr.cost(mode)[sub.day_i.isin([d for d in days if d <= end - 3])].mean()), 4),
                             oos_cost=round(float(fr.cost(mode)[sub.day_i.isin([d for d in days if d > end - 3])].mean()), 4),
                             oos_mean_all_signal=r_all["oos"]["mean_net"], oos_n_all_signal=r_all["oos"]["n"])
        out["promotions"].append(dict(
            cand_id=m["cand_id"], promoted_at=m["promoted_at"], conds=m["conds"],
            recorded_dev=m["dev"]["mean_net"] if m["dev"] else None,
            recorded_oos=m["oos"]["mean_net"] if m["oos"] else None,
            recomputed=rec,
            cost_basis_gap_pp=round(((rec["stored"]["oos_mean"] or 0) - (rec["fixed060"]["oos_mean"] or 0)), 4),
            dev_basis_shift_pp=round(((rec["fixed060"]["dev_mean"] or 0) - (rec["stored"]["dev_mean"] or 0)), 4)))

    # 같은 표본(HF 결합)에서 비용 기준만 바꾼 후보 성능 차이 — 대표 후보 6식 + 피처셋 최고식
    base = df[(df.micro_ts.notna()) & (df.hf_ts.fillna(0) > 0)].copy()
    days = sorted(int(x) for x in base.day_i.unique())
    if len(days) >= 4:
        fr = Frame(base)
        dev_days, oos_days = days[:-2], days[-2:]
        cands = [m["conds"] for m in metas] + [h["conds"] for h in hmetas]
        rows = []
        for conds in cands:
            a = fr.run(conds, dev_days, oos_days, cost_mode="stored", spec="x5", selection="fifo")
            b = fr.run(conds, dev_days, oos_days, cost_mode="fixed060", spec="x5", selection="fifo")
            rows.append(dict(conds=conds, n_sig=a["n_sig"],
                             measured_oos=a["oos"]["mean_net"], fixed060_oos=b["oos"]["mean_net"],
                             delta=round((a["oos"]["mean_net"] or 0) - (b["oos"]["mean_net"] or 0), 4),
                             oos_n=a["oos"]["n"], ci_lo=a["ci_lo"]))
        out["same_sample_candidates"] = dict(selection="fifo", days=[dev_days, oos_days], rows=rows,
                                             mean_delta=round(float(np.mean([r["delta"] for r in rows])), 4),
                                             note=("같은 선택·같은 행에서 비용 기준만 0.60 → 실측으로 바꾼 차이."
                                                   " 실측 평균 비용이 0.3775%라 0.60% 고정은 건당 +0.22%p 과대 차감이다."))
    return out


# ─────────────────────────────────────────────────────────────── 5·6. 승격 재검증
def section_promotions(df):
    _, metas, hmetas = promotion_conds()
    win_lo, win_hi = 20780, int(df.day_i.max())
    latest_days = list(range(win_lo, win_hi + 1))
    out = dict(status="ok", latest_window=[win_lo, win_hi], items=[], holds=[],
               selection="fifo",
               note=("latest = 현재 10일 창 전체 재판정(DEV 8일/OOS 2일), independent_future = 그 후보의"
                     " 원래 OOS 마지막 날 **다음** 날들만. 표본이 적으면 판정하지 않는다(n 표기)."))
    for m in metas:
        end = int(m["oos_end"])
        fut = [d for d in newest_days(df) if d > end]
        latest = df[df.day_i.isin(latest_days)]
        fr_l = Frame(latest)
        r_latest = fr_l.run(m["conds"], latest_days[:-2], latest_days[-2:], cost_mode="stored",
                            selection="fifo")
        r_latest_all = fr_l.run(m["conds"], latest_days[:-2], latest_days[-2:], cost_mode="stored",
                                selection="all")
        item = dict(cand_id=m["cand_id"], promoted_at=m["promoted_at"], spec=m["spec"],
                    conds=m["conds"], original=dict(dev=m["dev"], oos=m["oos"],
                                                    eps_ci_lo=m.get("ep_ci_lo"), ci_lo=m.get("ci_lo"),
                                                    oos_days=[m["oos_start"], m["oos_end"]]),
                    latest=dsig(r_latest), latest_all_signal=dsig(r_latest_all))
        if fut:
            sub = df[df.day_i.isin([d for d in latest_days if d <= end] + fut)]
            fr = Frame(sub)
            r_fut = fr.run(m["conds"], [d for d in latest_days if d <= end], fut, cost_mode="stored",
                           selection="fifo")
            r_fut_all = fr.run(m["conds"], [d for d in latest_days if d <= end], fut,
                               cost_mode="stored", selection="all")
            item["independent_future"] = dict(days=fut, fifo=dsig(r_fut),
                                              all_signal=dsig(r_fut_all))
        out["items"].append(item)
    for h in hmetas:
        fl = Frame(df[df.day_i.isin(latest_days)])
        r = fl.run(h["conds"], latest_days[:-2], latest_days[-2:],
                   cost_mode="stored", spec=h["spec"], selection="fifo")
        r_all = fl.run(h["conds"], latest_days[:-2], latest_days[-2:],
                       cost_mode="stored", spec=h["spec"], selection="all")
        out["holds"].append(dict(cand_id=h["cand_id"], spec=h["spec"], reason=h["reason"],
                                 original_dev=h["dev_mean_net"], original_oos=h["oos_mean_net"],
                                 conds=h["conds"], latest=dsig(r), latest_all_signal=dsig(r_all)))
    return out


def newest_days(df):
    d = sorted(int(x) for x in df.day_i.unique())
    return d[-3:]


# ─────────────────────────────────────────────────────────────── 7. 수신시각 유/무
def section_receipt(df, receipt_stats):
    out = dict(status="ok", **receipt_stats)
    sub = df.copy()
    grp = {}
    for g, s in sub.groupby("receipt_group"):
        grp[g] = dict(rows=int(len(s)), symbols=int(s.symbol.nunique()),
                      days=int(s.day_i.nunique()),
                      day_list=sorted(s.day.unique().tolist())[:12],
                      events=int(s.lab5_120.sum()),
                      event_rate=round(float(s.lab5_120.mean()), 4),
                      mean_cost=round(float(s.cost_pct.mean()), 4),
                      measured_rate=round(float((s.cost_src == "measured").mean()), 4),
                      mean_x5_gross=round(float(s.x5_gross.mean()), 4),
                      mean_x5_net_stored=round(float(s.x5_net.mean()), 4),
                      mean_x5_net_fixed060=round(float((s.x5_gross - FIXED_COST).mean()), 4),
                      mean_same_day_rank=round(float(s.groupby("day_i").x5_net.mean().mean()), 4),
                      mean_delay=round(float(s.delay_s.mean()), 2),
                      median_delay=round(float(s.delay_s.median()), 2))
    out["groups"] = grp
    out["by_day"] = [dict(day=str(g.day.iloc[0]), rows=int(len(g)),
                          no_source=int((~g.receipt).sum()),
                          no_source_rate=round(float((~g.receipt).mean()), 4),
                          mean_net_fixed060=round(float((g.x5_gross - FIXED_COST).mean()), 4))
                     for _, g in sub.groupby("day_i")]
    # 같은 날 안에서 두 집단이 함께 있는 day 만 진짜 대조가 된다(수신 유/무 효과와 날짜 효과 분리).
    mixed = [int(d) for d, g in sub.groupby("day_i")
             if g.receipt.any() and (~g.receipt).any()]
    out["same_day_control"] = []
    for d in mixed:
        g = sub[sub.day_i == d]
        a, b = g[~g.receipt], g[g.receipt]
        out["same_day_control"].append(dict(
            day=str(g.day.iloc[0]), no_source_rows=int(len(a)), confirmed_rows=int(len(b)),
            no_source=dict(event_rate=round(float(a.lab5_120.mean()), 4),
                           mean_net_fixed060=round(float((a.x5_gross - FIXED_COST).mean()), 4),
                           median_net_fixed060=round(float((a.x5_gross - FIXED_COST).median()), 4),
                           mean_mae=round(float(a.mae120.mean()), 4)),
            confirmed=dict(event_rate=round(float(b.lab5_120.mean()), 4),
                           mean_net_fixed060=round(float((b.x5_gross - FIXED_COST).mean()), 4),
                           median_net_fixed060=round(float((b.x5_gross - FIXED_COST).median()), 4),
                           mean_mae=round(float(b.mae120.mean()), 4)),
            delta_net_pp=round(float((a.x5_gross - FIXED_COST).mean() - (b.x5_gross - FIXED_COST).mean()), 4)))
    out["note"] = ("수신 기록이 없는 표본은 2026-11-21 한 날에만 있다(그날의 8.4%). 그래서 두 집단의"
                   " 전체 평균 차이는 날짜 효과와 섞인다 — 같은 날 대조(same_day_control)를 함께 본다.")
    # 수신 지연 구간별 성과(확인된 수신만)
    conf = sub[sub.receipt].copy()
    bins = [0, 60, 120, 180, 300, 601]
    conf["bin"] = pd.cut(conf.delay_s, bins=bins, right=True,
                         labels=["0-60s", "61-120s", "121-180s", "181-300s", "301-600s"])
    out["delay_bins"] = [dict(bin=str(k), rows=int(len(g)),
                              events=int(g.lab5_120.sum()),
                              event_rate=round(float(g.lab5_120.mean()), 4),
                              mean_net=round(float(g.x5_net.mean()), 4))
                         for k, g in conf.groupby("bin", observed=True)]
    return out


# ─────────────────────────────────────────────────────────────── 2. 미포착 급등·반등 실패
def section_missed(df):
    """미포착 급등(사건인데 어떤 승격 공식도 조건을 만족하지 못한 행)과
    반등 실패(승격 공식이 선택했는데 net<0) 집단의 특징을 대조군과 비교한다."""
    promos, metas, _ = promotion_conds()
    latest_days = list(range(20780, int(df.day_i.max()) + 1))
    sub = df[df.day_i.isin(latest_days)].copy()
    fr = Frame(sub)
    mask_any = np.zeros(len(sub), dtype=bool)
    per_cond = []
    for conds in promos:
        m = E._mask(sub, conds)
        per_cond.append(int(m.sum()))
        mask_any |= m
    ev = sub.lab5_120.fillna(0).values.astype(bool)
    sub["hit_any"] = mask_any
    captured = int((ev & mask_any).sum())
    missed = int((ev & ~mask_any).sum())
    out = dict(status="ok", days=[latest_days[0], latest_days[-1]], rows=int(len(sub)),
               events=int(ev.sum()), event_rate=round(float(ev.mean()), 4),
               captured_by_any_cond=captured, missed=missed,
               recall=round(captured / max(int(ev.sum()), 1), 4),
               per_promotion_signal_rows=per_cond)

    # (a) 미포착 급등 vs 포착 급등 — 참고: 승격 공식이 ret_from_open 문턱을 포함하므로 이 차이는
    #     정의상 당연하다(정보 없음). 그래서 판단은 (b)로 한다.
    a = sub[ev & ~mask_any]
    b = sub[ev & mask_any]
    rows = []
    for f in SETS["mx"]:
        col = E.FCOL[f]
        x, y = a[col].values.astype(float), b[col].values.astype(float)
        if np.isfinite(x).sum() < 50 or np.isfinite(y).sum() < 50:
            continue
        auc = E._auc(np.concatenate([x, y])[np.isfinite(np.concatenate([x, y]))],
                     np.concatenate([np.zeros(len(x)), np.ones(len(y))])[np.isfinite(np.concatenate([x, y]))])
        rows.append(dict(feature=f, missed_mean=round(float(np.nanmean(x)), 5),
                         captured_mean=round(float(np.nanmean(y)), 5), auc=round(auc, 4) if auc else None))
    rows = [r for r in rows if r["auc"] is not None]
    out["missed_vs_captured"] = dict(
        items=sorted(rows, key=lambda r: -abs((r["auc"] or .5) - .5))[:14],
        note=("승격 공식이 ret_from_open·ret60 문턱을 포함하므로 미포착<->포착 차이는 정의상 당연하다."
              " 진짜 연구 질문은 아래 (b) 미포착 급등 vs **비사건** 이다."))

    # (b) 미포착 급등 vs 비사건 — 포착된 급등을 대조군에서 빼서 '포착된 것의 특징'이 섞이지 않게 한다.
    keep = (ev & ~mask_any) | (~ev)
    d = sub[keep].copy()
    d["missed_ev"] = (ev & ~mask_any)[keep].astype(int)
    cen = E.census(d[d.hf_ts.fillna(0) > 0], "mx", "missed", quiet=True, event_col="missed_ev")
    out["missed_census"] = [dict(feature=x["feature"], auc=x["auc"], lift=x["lift"],
                                 thr=x["thr"], direction=x["direction"],
                                 event_hit=x["event_hit"]) for x in cen[:10]]

    # (c) 미포착 급등 전조 후보를 DEV 로 고르고 OOS 로 채점
    days = sorted(int(x) for x in d.day_i.unique())
    if len(days) >= 5:
        dev_days, oos_days = days[:-2], days[-2:]
        dhf = d[d.hf_ts.fillna(0) > 0]
        cen_hf = E.census(dhf[dhf.day_i.isin(dev_days)], "mx", "missed-dev", quiet=True,
                          event_col="missed_ev")
        atoms = atoms_from_census(cen_hf, top=8, variants=2)
        cands = candidates_from_atoms(atoms, max_pairs=80)
        frh = Frame(dhf)
        rows = []
        for conds in cands:
            r = frh.run(conds, dev_days, oos_days, cost_mode="stored")
            rows.append(r)
        ok = [r for r in rows if (r["dev"]["n"] or 0) >= 200 and (r["oos"]["n"] or 0) >= 20]
        best = max(ok, key=lambda r: (r["dev"]["prec"] or 0)) if ok else None
        out["missed_precursor"] = dict(
            dev_days=dev_days, oos_days=oos_days, n_cand=len(rows), n_evaluable=len(ok),
            best=dsig(best) if best else None,
            note=("목표는 '미포착 급등'의 재현이므로 DEV 정밀도로 고르고 OOS 순손익으로 채점했다."
                  " DEV 200건·OOS 20건 이상만 후보로 남긴다(좁은 공식의 우연한 100%를 막는다)."))

    # (d) 반등 실패: 승격 공식이 조건을 만족한 행 중 net<0 vs net>=0
    sel = sub[mask_any].copy()
    fail = sel[sel.x5_net < 0]
    succ = sel[sel.x5_net >= 0]
    rows = []
    for f in SETS["mx"]:
        col = E.FCOL[f]
        x, y = fail[col].values.astype(float), succ[col].values.astype(float)
        if np.isfinite(x).sum() < 50 or np.isfinite(y).sum() < 50:
            continue
        rows.append(dict(feature=f, fail_mean=round(float(np.nanmean(x)), 5),
                         succ_mean=round(float(np.nanmean(y)), 5)))
    out["reversal_failure"] = dict(
        selected_rows=int(len(sel)), fail_rows=int(len(fail)), success_rows=int(len(succ)),
        fail_rate=round(float(len(fail) / max(len(sel), 1)), 4),
        fail_mean_net=round(float(fail.x5_net.mean()), 4) if len(fail) else None,
        succ_mean_net=round(float(succ.x5_net.mean()), 4) if len(succ) else None,
        fail_mean_mae=round(float(fail.mae120.mean()), 4) if len(fail) else None,
        succ_mean_mae=round(float(succ.mae120.mean()), 4) if len(succ) else None,
        by_delay=dict(fail=round(float(fail.delay_s.mean()), 1) if len(fail) else None,
                      succ=round(float(succ.delay_s.mean()), 1) if len(succ) else None),
        by_cost=dict(fail=round(float(fail.cost_pct.mean()), 4) if len(fail) else None,
                     succ=round(float(succ.cost_pct.mean()), 4) if len(succ) else None),
        feature_diff=sorted(rows, key=lambda r: -abs(r["fail_mean"] - r["succ_mean"]))[:12])
    # (e) 실패 필터 실험 — 선택된 신호에 호가 불균형 조건을 더하면 OOS 순손익이 좋아지는가
    days = sorted(int(x) for x in sub.day_i.unique())
    if len(days) >= 5:
        dev_days, oos_days = days[:-2], days[-2:]
        fr = Frame(sub)
        trials = []
        base = promos[0]
        for f in ("depth_imb", "size5_imb", "bar5_imb", "spread_bp"):
            col = E.FCOL[f]
            x = sub[col].values.astype(float)[mask_any]
            x = x[np.isfinite(x)]
            for q in (0.25, 0.5):
                if not len(x):
                    continue
                thr = float(np.quantile(x, q))
                for op in (">=", "<="):
                    conds = base + [dict(feature=f, op=op, thr=thr)]
                    r = fr.run(conds, dev_days, oos_days, cost_mode="stored", selection="all")
                    trials.append(dict(conds=conds, dev_net=r["dev"]["mean_net"],
                                       dev_n=r["dev"]["n"], oos_net=r["oos"]["mean_net"],
                                       oos_n=r["oos"]["n"], oos_prec=r["oos"]["prec"],
                                       ci_lo=r["ci_lo"]))
        base_run = fr.run(base, dev_days, oos_days, cost_mode="stored", selection="all")
        out["failure_filter"] = dict(
            base=dict(conds=base, dev_net=base_run["dev"]["mean_net"],
                      oos_net=base_run["oos"]["mean_net"], oos_n=base_run["oos"]["n"],
                      oos_prec=base_run["oos"]["prec"]),
            trials=sorted(trials, key=lambda r: -(r["oos_net"] or -99))[:10],
            note=("승격 1호식에 마이크로 조건을 하나 더 붙였을 때 OOS 순손익. 필터 문턱은 DEV 분포에서만"
                  " 골랐고 OOS 로 고르지 않았다(상위 10개는 참고용 정렬)."))
    return out


# ─────────────────────────────────────────────────────────────── 집행 가능 가격
def section_executable(df):
    """15초 호가 스냅숏의 최우선 매도호가(ask1)로 **판단 시각에 살 수 있었던 가격**과
    엔진이 가정한 진입가(수신 후 첫 봉 시가)를 비교하고, 그 가격으로 라벨을 다시 낸다."""
    hf = df[(df.hf_ts.fillna(0) > 0) & (df.micro_ts.notna())].copy()
    if hf.empty:
        return dict(status="empty")
    o = ro(OBHF)
    asks = {}
    for mk, g in hf.groupby("symbol"):
        need = sorted({int(t) for t in g.hf_ts})
        for i in range(0, len(need), 300):
            part = need[i:i + 300]
            q = ",".join("?" * len(part))
            for m_, t_, a_ in o.execute(
                    f"select market, ts, ask1 from ob_hf where market=? and ts in ({q})",
                    tuple([mk] + part)):
                asks[(m_, int(t_))] = float(a_)
    o.close()
    hf["ask1"] = [asks.get((m_, int(t_))) for m_, t_ in zip(hf.symbol, hf.hf_ts)]
    hf = hf[hf.ask1.notna() & (hf.ask1 > 0)]
    b = ro(BARS)
    # (종목, 진입봉) 시가를 한 번에 읽는다
    q = "select market, ts_utc, open, high, low, close from candles_1m where market in (%s) and ts_utc>=?"
    parts = []
    mk = sorted(hf.symbol.unique())
    lo = datetime.fromtimestamp(int(hf.entry_ts.min()) - 120, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    for i in range(0, len(mk), 40):
        p = mk[i:i + 40]
        parts.append(pd.read_sql_query(q % ",".join("?" * len(p)), b, params=tuple(p) + (lo,)))
    b.close()
    bars = pd.concat(parts, ignore_index=True)
    bars["ts"] = ((pd.to_datetime(bars.ts_utc) - pd.Timestamp("1970-01-01")) // pd.Timedelta("1s")).astype("int64")
    paths = {m_: g.sort_values("ts") for m_, g in bars.groupby("market")}
    rec = []
    for mk, g in hf.groupby("symbol"):
        p = paths.get(mk)
        if p is None:
            continue
        ts = p.ts.values.astype(np.int64)
        hi = p.high.values.astype(float)
        lo_ = p.low.values.astype(float)
        cl = p.close.values.astype(float)
        op = p.open.values.astype(float)
        jj, ci, rows = [], [], []
        brk = np.flatnonzero(np.diff(ts) > E.GAP_MAX_MIN * 60)
        seg_end = np.concatenate([brk, [len(ts) - 1]])
        for r in g.itertuples():
            j = int(np.searchsorted(ts, int(r.entry_ts)))
            if j >= len(ts) or ts[j] != int(r.entry_ts):
                continue
            c_ = int(np.searchsorted(ts, int(r.entry_ts) + E.HOLD * 60, side="right") - 1)
            # 세션(3분 초과 공백) 경계를 넘지 않는다 — 엔진의 ci 와 같게 만든다.
            k = int(np.searchsorted(seg_end, j, side="left"))
            c_ = min(c_, int(seg_end[k]))
            if c_ <= j:
                continue
            jj.append(j)
            ci.append(c_)
            rows.append(r)
        if not jj:
            continue
        jj = np.array(jj, dtype=np.int64)
        ci = np.array(ci, dtype=np.int64)
        ent = op[jj].astype(float)
        ask = np.array([float(r.ask1) for r in rows])
        lab = E._exit_labels(ts, hi, lo_, cl, jj, ci, ent)
        lab2 = E._exit_labels(ts, hi, lo_, cl, jj, ci, ask)
        for q, r in enumerate(rows):
            rec.append(dict(symbol=r.symbol, day=r.day, bar_ts=int(r.bar_ts), entry_ts=int(r.entry_ts),
                            hf_lag=r.hf_lag_s, price=float(r.price), entry_open=float(ent[q]),
                            ask1=float(ask[q]), x5_stored=float(r.x5_gross),
                            x5_recomputed=float(lab["x5"]["gross"][q]),
                            x5_ask=float(lab2["x5"]["gross"][q]),
                            x4_stored=float(r.x4_gross), x4_recomputed=float(lab["x4"]["gross"][q]),
                            x4_ask=float(lab2["x4"]["gross"][q]),
                            cost_stored=float(r.cost_pct), spread=float(r.spread_bp),
                            receipt=bool(r.receipt), lab5=int(r.lab5_120)))
    d = pd.DataFrame(rec)
    if d.empty:
        return dict(status="no_path")
    d["entry_gap_pct"] = (d.entry_open / d.ask1 - 1.0) * 100.0
    d["dual_cost_net"] = d.x5_stored - d.cost_stored
    d["exec_net"] = d.x5_ask - E.FEE_ROUND_TRIP * 100.0     # ask 진입에는 스프레드가 이미 들어있다
    d["basis_only_net"] = d.x5_stored - E.FEE_ROUND_TRIP * 100.0
    lag_bins = pd.cut(d.hf_lag, [-1, 15, 60, 180, 360],
                      labels=["<=15s", "16-60s", "61-180s", "181-360s"])
    out = dict(
        status="ok", rows=int(len(d)), symbols=int(d.symbol.nunique()),
        reproduction=dict(x5_max_abs_diff=round(float((d.x5_recomputed - d.x5_stored).abs().max()), 6),
                          x5_mismatch_gt_0p01=int((d.x5_recomputed - d.x5_stored).abs().gt(0.01).sum()),
                          x4_max_abs_diff=round(float((d.x4_recomputed - d.x4_stored).abs().max()), 6)),
        entry_gap=dict(mean_pct=round(float(d.entry_gap_pct.mean()), 4),
                       median_pct=round(float(d.entry_gap_pct.median()), 4),
                       p05=round(float(d.entry_gap_pct.quantile(.05)), 4),
                       p95=round(float(d.entry_gap_pct.quantile(.95)), 4),
                       share_open_above_ask=round(float((d.entry_gap_pct > 0).mean()), 4)),
        net=dict(engine_net_mean=round(float(d.dual_cost_net.mean()), 4),
                 exec_net_mean=round(float(d.exec_net.mean()), 4),
                 basis_only_mean=round(float(d.basis_only_net.mean()), 4),
                 delta_exec_minus_engine=round(float((d.exec_net - d.dual_cost_net).mean()), 4),
                 delta_exec_minus_basis=round(float((d.exec_net - d.basis_only_net).mean()), 4)),
        by_lag=[dict(bin=str(k), rows=int(len(g)),
                     gap_mean=round(float(g.entry_gap_pct.mean()), 4),
                     engine_net=round(float(g.dual_cost_net.mean()), 4),
                     exec_net=round(float(g.exec_net.mean()), 4))
                for k, g in d.groupby(lag_bins, observed=True)],
        by_day=[dict(day=g.day.iloc[0], rows=int(len(g)),
                     gap_mean=round(float(g.entry_gap_pct.mean()), 4),
                     engine_net=round(float(g.dual_cost_net.mean()), 4),
                     exec_net=round(float(g.exec_net.mean()), 4))
                for _, g in d.groupby("day")],
        spread_note="ask1 은 표본이 쓴 15초 스냅숏(hf_ts)의 최우선 매도호가, 진입가는 수신 후 첫 1분봉 시가.")
    return out


# ─────────────────────────────────────────────────────────────── 조립
def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--sections", default="all")
    ap.add_argument("--out", default=str(OUT))
    ap.add_argument("--cache", default=None, help="표본 스냅숏(pickle). 없으면 지금 DB 로 만들어 저장")
    a = ap.parse_args(argv)
    want = set(["all"] if a.sections == "all" else a.sections.split(","))
    c = ro(EDB)
    log("load samples")
    df = load_samples(c, a.cache)
    c.close()
    fp = fingerprint(df)
    log(f"snapshot {fp}")
    df, rstat = attach_receipts(df)
    log(f"rows={len(df)} receipt confirmed={rstat['confirmed']} no_source={rstat['no_source']}")

    out = dict(schema="p108_research_focus/1.0.0",
               generated_at=datetime.now(KST).isoformat(timespec="seconds"),
               engine=E.ENGINE_VERSION, exit=E.EXIT_VERSION,
               source=str(EDB),
               snapshot=fp,
               note=("모든 수치는 표본 원장(p108_samples)에서 직접 계산했다. OOS 는 선택에 쓰지 않았다"
                     "(후보 선택은 DEV). 비용은 표본의 cost_pct(실측 스프레드+0.10%) 또는 명시한 고정값."),
               samples=dict(rows=int(len(df)), symbols=int(df.symbol.nunique()),
                            days=sorted(df.day.unique().tolist()),
                            cost_src=df.cost_src.value_counts().to_dict()))
    if want & {"all", "features"}:
        log("section featureset")
        out["featureset_compare"] = section_featureset(df)
    if want & {"all", "cost"}:
        log("section cost")
        out["cost_compare"] = section_cost(df)
    if want & {"all", "promotions"}:
        log("section promotions")
        out["promotions_reverify"] = section_promotions(df)
    if want & {"all", "receipt"}:
        log("section receipt")
        out["receipt_split"] = section_receipt(df, rstat)
    if want & {"all", "missed"}:
        log("section missed")
        out["missed_surge"] = section_missed(df)
    if want & {"all", "exec"}:
        log("section executable")
        out["executable_price"] = section_executable(df)
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, default=str)
    log(f"wrote {a.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
