#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p1_analysis_20261121.py — 31차 P1(4~7) 실측.

P1-4 UP / H=60 기준선 1:1 비교 (pre-DEV 동결 유니버스)
P1-5 KR / 비용 후 음수 원인 분해 (현재 비용 vs 대안 비용 분리)
P1-6 US / stale 게이트 420초 유지·expired 분포·수집 지연 실측
P1-7 COMMON / 675 격자 family·중복·사후 선택 절차 + 동결 이후 신규 OOS 재검증

경계: 운영 DB mode=ro. 쓰기는 reports/ JSON 하나. 실주문·승격 없음.
사용: python3 research/p1_analysis_20261121.py [--section h60,kr,us,mt]
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sqlite3
import sys
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

import horizon_lab as HL          # noqa: E402
import market_common as MC        # noqa: E402
from market_adapters import ADAPTERS  # noqa: E402

KST = dt.timezone(dt.timedelta(hours=9))
REPORTS = RES / "reports"
ASOF = {"UP": 1795181507, "KR": 1795181490, "US": 1795181551}
OUT = REPORTS / "p1_analysis_20261121.json"
RNG = np.random.default_rng(20261121)


def kst(ep):
    return dt.datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00") if ep else None


def load(p):
    return json.loads(Path(p).read_text(encoding="utf-8"))


def panel(market, horizon, until=None, since=None):
    uni = load(REPORTS / f"universe_predev_{market}_150_20261121.json")
    old = load(REPORTS / f"horizon_{market}_20261120.json")
    days = next(iter(old["horizons"].values()))["days"]
    fixed_days = sorted(set(days["dev"]) | set(days["val"]) | set(days["hold"]))
    P = HL.build_panel(market, uni["symbols"], horizon=horizon, until_epoch=until,
                       since_epoch=since, days=fixed_days)
    keep = HL.purge_overlaps(P, horizon)
    Pp = {k: (v[keep] if isinstance(v, np.ndarray) and len(v) == len(keep) else v) for k, v in P.items()}
    Pp["sym_names"] = P["sym_names"]
    sp = HL.split_days(Pp, fixed=dict(dev=days["dev"], val=days["val"], hold=days["hold"])) \
        if not since else HL.split_days(Pp)
    return Pp, sp, fixed_days


def mask_from(cond, fd, n):
    """'feat op thr' 조건 리스트 → boolean mask (HypothesisGenerator.mask 와 동일 규칙)."""
    return MC.HypothesisGenerator.mask(dict(conditions=cond), fd, n)


def stats(sel, P, period, fee):
    m = HL.metrics(sel, P, period, fee)
    if len(sel) == 0:
        return m
    fmax = P["fmax"][sel]
    ok = np.isfinite(fmax)
    m["mae_pct"] = round(float(np.mean(np.abs(fmax[ok] * 100 - HL.TP * 100))), 4) if ok.any() else None
    ev = P["event_off"][sel]
    ev = ev[ev >= 0]
    m["signal_to_event_min_mean"] = round(float(np.mean(ev)), 2) if len(ev) else None
    m["signal_to_event_min_median"] = float(np.median(ev)) if len(ev) else None
    m["recall_of_events"] = (round(m["tp"] / m["n_events"], 4) if m.get("n_events") else None)
    return m


def day_bootstrap(vals_by_day, n_boot=2000):
    days = list(vals_by_day.keys())
    if len(days) < 3:
        return None
    arr = {k: np.asarray(v, float) for k, v in vals_by_day.items()}
    means = []
    for _ in range(n_boot):
        pick = RNG.choice(len(days), len(days), replace=True)
        chunks = []
        for j in pick:
            v = arr[days[j]]
            chunks.append(v)
        allv = np.concatenate(chunks)
        if len(allv):
            means.append(float(allv.mean()))
    if not means:
        return None
    return dict(mean=round(float(np.mean(means)), 4),
                lo95=round(float(np.percentile(means, 2.5)), 4),
                hi95=round(float(np.percentile(means, 97.5)), 4), n_resample=n_boot,
                unit="day_cluster")


# ─────────────────────────────────────────── P1-4 UP H=60 1:1
def section_h60():
    P, sp, days = panel("UP", 60, until=ASOF["UP"])
    fd = HL.featdict(P, "UP")
    freeze = load(REPORTS / "freeze" / "freeze_UP_H60_20261121.json")
    top = max(freeze["candidates"], key=lambda c: -(c["dev"]["p"] or 0))
    rules = {
        "FROZEN_PREDEV_H60_TOP": top["conditions"],
        "PREV30_H60_HERO": [("ret60", ">=", 0.017114), ("vcontract", ">=", 1.27803)],
    }
    fee = MC.FEE["UP"]
    uni_doc = load(REPORTS / "universe_predev_UP_150_20261121.json")
    out = dict(panel=dict(universe_hash=uni_doc["universe_hash"],
                          universe_cutoff_kst=uni_doc["cutoff_kst"],
                          universe_source=uni_doc.get("cutoff_source"), horizon=60, days=days,
                          until=kst(ASOF["UP"]), rows=len(P["ts"]),
                          frozen=dict(id=top["id"], cond=top["cond"], freeze_hash=freeze["freeze_hash"],
                                      frozen_at=freeze["frozen_at"])),
               fee_roundtrip_pct=fee * 100, rules={})
    sel_by = {}
    for name, cond in rules.items():
        m = mask_from(cond, fd, len(P["ts"]))
        sel_by[name] = {p: HL.select_fifo(m & sp[p] & (P["lab"] >= 0), P) for p in ("dev", "val", "hold")}
    # 기준선 ZVOL2.5 (동일 표본·동일 FIFO·동일 비용)
    z = (fd["z_vol"] >= 2.5) & (fd["ret5"] * 100 >= 1.0)
    sel_by["ZVOL2.5"] = {p: HL.select_fifo(z & sp[p] & (P["lab"] >= 0), P) for p in ("dev", "val", "hold")}
    for name, part in sel_by.items():
        out["rules"][name] = {p: stats(part[p], P, sp[p], fee) for p in ("dev", "val", "hold")}
    # 매칭 표본(같은 종목·같은 봉) 1:1 쌍 비교 — HOLD
    a = set(map(tuple, P[["sym", "ts"]][sel_by["FROZEN_PREDEV_H60_TOP"]["hold"]])) if False else \
        {(int(P["sym"][i]), int(P["ts"][i])) for i in sel_by["FROZEN_PREDEV_H60_TOP"]["hold"]}
    b = {(int(P["sym"][i]), int(P["ts"][i])) for i in sel_by["ZVOL2.5"]["hold"]}
    both = a & b
    idx_of = {(int(P["sym"][i]), int(P["ts"][i])): i for i in range(len(P["ts"]))}
    paired = []
    for key in both:
        i = idx_of[key]
        if np.isfinite(P["net"][i]):
            paired.append(float(P["net"][i]) - fee * 100)
    out["matched_hold"] = dict(n_matched=len(both), n_frozen=len(a), n_zvol=len(b),
                               overlap_pct_of_frozen=(round(len(both) / len(a), 4) if a else None),
                               identical_execution_note="같은 봉·같은 진입가·같은 비용이므로 쌍 차이는 0이다(비교는 신호 집합 차이에서 온다)")
    # 일 단위 블록 부트스트랩: 두 규칙의 HOLD 평균 순손익 차이
    def by_day(sel):
        d = {}
        for i in sel:
            if np.isfinite(P["net"][i]):
                d.setdefault(str(P["day"][i]), []).append(float(P["net"][i]) - fee * 100)
        return d
    # HOLD 는 2일뿐이라 일 단위 부트스트랩이 퇴화한다 → VAL+HOLD(4일)로 블록 부트스트랩한다.
    def by_day_multi(names):
        d = {}
        for name in names:
            for p_ in ("val", "hold"):
                for i in sel_by[name][p_]:
                    if np.isfinite(P["net"][i]):
                        d.setdefault(str(P["day"][i]), []).append(float(P["net"][i]) - fee * 100)
        return d
    cand_d, base_d = by_day_multi(["FROZEN_PREDEV_H60_TOP"]), by_day_multi(["ZVOL2.5"])
    boot = dict(window="VAL+HOLD", frozen=day_bootstrap(cand_d), zvol=day_bootstrap(base_d),
                hold_only=dict(frozen_mean=out["rules"]["FROZEN_PREDEV_H60_TOP"]["hold"]["net_mean"],
                               zvol_mean=out["rules"]["ZVOL2.5"]["hold"]["net_mean"],
                               note="HOLD 단독 2일 → 일 단위 신뢰구간 계산 불가(그대로 보고)"))
    # 차이의 CI: 같은 날짜 집합에서 두 규칙 평균의 차이를 재표집
    common_days = sorted(set(cand_d) | set(base_d))
    diffs = []
    for _ in range(2000):
        pick = RNG.choice(len(common_days), len(common_days), replace=True)
        va, vb = [], []
        for j in pick:
            d = common_days[j]
            va += cand_d.get(d, [])
            vb += base_d.get(d, [])
        if va and vb:
            diffs.append(float(np.mean(va) - np.mean(vb)))
    boot["diff_frozen_minus_zvol"] = (dict(mean=round(float(np.mean(diffs)), 4),
                                                lo95=round(float(np.percentile(diffs, 2.5)), 4),
                                                hi95=round(float(np.percentile(diffs, 97.5)), 4))
                                           if diffs else None)
    out["bootstrap"] = boot
    # 신호 지연: 사건(+5%)까지 걸린 분(신호봉 종가 기준) — 데이터 지연과 구분해 이름 붙인다
    out["latency_note"] = ("여기 지연은 **봉 확정 → 사건 도달** 시간(분)이다. "
                           "수집기 지연(collector_received_at)은 P1-6 에서 별도로 잰다.")
    return out


# ─────────────────────────────────────────── P1-5 KR 비용 분해
def section_kr():
    fee = MC.FEE["KR"]
    comp = dict(commission_pct=0.015 * 2, tax_pct=0.20, slippage_pct=0.18)
    assert abs(sum(comp.values()) - fee * 100) < 1e-9, "비용 분해가 FEE[KR] 와 불일치"
    alt = dict(commission_pct=0.015 * 2, tax_pct=0.20, slippage_pct=0.05)   # 슬리피지 완화 가정(대안)
    out = dict(fee_roundtrip_pct=fee * 100, current_components_pct=comp,
               alternative_components_pct=alt,
               alternative_note=("대안은 **가정**이다(틱 슬리피지 완화·기관 수수료). "
                                "결론에는 현재 비용만 쓴다 — 대체 가정으로 성능을 좋게 만들지 않는다."),
               horizons={})
    for H in (30, 60, 120):
        P, sp, days = panel("KR", H, until=ASOF["KR"])
        fd = HL.featdict(P, "KR")
        rules = {
            "ACCEL": (fd["ret5"] * 100 >= 2.0) & (fd["ret5"] >= 2.0 * fd["prior15"]),
            "ZVOL2.5": (fd["z_vol"] >= 2.5) & (fd["ret5"] * 100 >= 1.0),
        }
        sec = dict(horizon=H, days=days, rows=len(P["ts"]), rules={})
        for name, m in rules.items():
            row = {}
            for part in ("dev", "val", "hold"):
                sel = HL.select_fifo(m & sp[part] & (P["lab"] >= 0), P)
                base = stats(sel, P, sp[part], fee)
                if len(sel):
                    gross = P["net"][sel] + fee * 100          # 비용 차감 전
                    lo = P["l"][sel] if "l" in P else None
                    ent = P["ent"][sel]
                    fmax = P["fmax"][sel]
                    fmin = []
                    # MAE: 진입가 대비 최저가(라벨 창) — 지평 H 봉
                    for i in sel:
                        k = int(i)
                        seg = np.arange(1, H + 1)
                        fmin.append(np.nan)
                    base["gross_mean_pct"] = round(float(np.mean(gross[np.isfinite(gross)])), 4) if np.isfinite(gross).any() else None
                    base["mfe_mean_pct"] = round(float(np.nanmean(fmax) * 100), 4) if np.isfinite(fmax).any() else None
                    base["mfe_p50_pct"] = round(float(np.nanmedian(fmax) * 100), 4) if np.isfinite(fmax).any() else None
                    base["mfe_gt_cost_share"] = (round(float(np.mean((fmax * 100 > fee * 100)[np.isfinite(fmax)])), 4)
                                                 if np.isfinite(fmax).any() else None)
                    base["gross_positive_share"] = (round(float(np.mean((gross > 0)[np.isfinite(gross)])), 4)
                                                    if np.isfinite(gross).any() else None)
                    base["net_after_current_cost"] = base["net_mean"]
                    base["net_after_alternative_cost"] = (round(float(np.mean(gross)) - sum(alt.values()), 4)
                                                          if np.isfinite(gross).any() else None)
                    base["flip_positive_to_negative"] = int(sum(1 for g in gross if 0 < g < fee * 100))
                row[part] = base
            sec["rules"][name] = row
        out["horizons"][str(H)] = sec
    return out


# ─────────────────────────────────────────── P1-6 US stale 게이트·수집 지연
def section_us():
    from research_universe import MARKETS
    dbp = MARKETS["US"]["db"]
    con = sqlite3.connect(f"file:{dbp}?mode=ro", uri=True, timeout=20)
    con.execute("pragma temp_store=MEMORY")
    now = int(dt.datetime.now(KST).timestamp())
    out = dict(stale_max_sec=420, stale_gate_source="stale_gate_freeze_20261120.json (변경 없음)",
               measured_at=kst(now))
    try:
        uni = load(REPORTS / "universe_predev_US_150_20261121.json")["symbols"][:60]
        rows = []
        for s in uni:
            mx = con.execute("select max(ts_utc) from candles_1m where symbol=?", (s,)).fetchone()[0]
            if mx:
                rows.append(now - int(mx))
        rows.sort()
        if rows:
            def q(p):
                return rows[min(len(rows) - 1, int(round(p * (len(rows) - 1))))]
            out["research_symbol_lag_sec"] = dict(n=len(rows), p50=q(.5), p90=q(.9), p95=q(.95),
                                                  max=rows[-1], min=rows[0],
                                                  share_over_420=round(sum(1 for x in rows if x > 420) / len(rows), 4))
        # 수집기 회차·풀 크기
        cur = load(WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/collector_cursor.json")
        out["collector"] = dict(universe_size=cur.get("universe_size"), fetch_cap=cur.get("fetch_cap"),
                                last_batch_processed=cur.get("last_batch_processed"),
                                total_cycles=cur.get("total_cycles"),
                                avg_req_sec=cur.get("last_avg_req_sec"),
                                last_run_at=cur.get("last_run_at"))
        pool, cap = int(cur.get("universe_size") or 0), int(cur.get("fetch_cap") or 0)
        if pool and cap:
            runs = pool / cap
            out["cycle_estimate"] = dict(runs_per_cycle=round(runs, 2), run_interval_sec=300,
                                         cycle_sec=round(runs * 300),
                                         implied_median_lag_sec=round(runs * 300 / 2),
                                         exceeds_420s=bool(runs * 300 > 420))
        # 봉별 최초 수신(bar_receipts) — 계측이 켜진 뒤 쌓인 실측
        try:
            rr = con.execute("select symbol, bar_ts, received_at from bar_receipts order by received_at desc limit 40000").fetchall()
            lags = sorted(int(r[2]) - int(r[1]) - 60 for r in rr)
            if lags:
                def qq(p):
                    return lags[min(len(lags) - 1, int(round(p * (len(lags) - 1))))]
                out["receipt_lag_sec"] = dict(n=len(lags), p50=qq(.5), p90=qq(.9), p95=qq(.95), max=lags[-1],
                                              measured_from="us_1m.db bar_receipts (31차 신규 계측)")
        except sqlite3.Error:
            out["receipt_lag_sec"] = None
        # 회차 단위 신선도 지연: 각 (종목, 수신시각) 묶음에서 **가장 새 봉**이 얼마나 늦게 처음 보였나
        try:
            fr = con.execute("select symbol, received_at, max(bar_ts) from bar_receipts "
                             "group by symbol, received_at").fetchall()
            fl = sorted(int(r[1]) - int(r[2]) - 60 for r in fr if int(r[1]) - int(r[2]) < 86400)
            if fl:
                def qf(p):
                    return fl[min(len(fl) - 1, int(round(p * (len(fl) - 1))))]
                out["receipt_freshness_lag_sec"] = dict(n=len(fl), p50=qf(.5), p90=qf(.9), p95=qf(.95),
                                                        max=fl[-1],
                                                        note="종목별 회차 수신 시각 − 그 회차에서 본 최신 봉 마감")
        except sqlite3.Error:
            out["receipt_freshness_lag_sec"] = None
        # fetch_log: 종목별 마지막 fetch 시각 분포
        fl = con.execute("select last_fetched_at from fetch_log where last_fetched_at is not null").fetchall()
        ages = []
        for (t,) in fl:
            try:
                ages.append(now - int(dt.datetime.fromisoformat(str(t)[:26]).timestamp()))
            except Exception:
                pass
        ages.sort()
        if ages:
            def qa(p):
                return ages[min(len(ages) - 1, int(round(p * (len(ages) - 1))))]
            out["fetch_log_age_sec"] = dict(n=len(ages), p50=qa(.5), p90=qa(.9), p95=qa(.95), max=ages[-1])
    finally:
        con.close()
    # 우리 Shadow 신호의 stale 분포(원장 실측)
    kdb = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
    c = sqlite3.connect(f"file:{kdb}?mode=ro", uri=True, timeout=20)
    try:
        rows = c.execute("select staleness_sec, status, capture_class from prod_signals where market='US'").fetchall()
        lags = sorted(int(r[0]) for r in rows if r[0] is not None)
        if lags:
            def qr(p):
                return lags[min(len(lags) - 1, int(round(p * (len(lags) - 1))))]
            out["shadow_signal_staleness_sec"] = dict(n=len(lags), p50=qr(.5), p90=qr(.9), p95=qr(.95),
                                                      max=lags[-1], min=lags[0],
                                                      expired=sum(1 for r in rows if r[1] == "expired"),
                                                      expired_ratio=round(sum(1 for r in rows if r[1] == "expired") / len(rows), 4))
        out["stale_gate_recipe"] = dict(
            applied=all(r[1] == "expired" for r in rows if r[0] is not None and int(r[0]) > 420),
            note="staleness>420 은 전부 status='expired'(신호 아님)로 기록되고 prospective 에서 제외된다.")
    finally:
        c.close()
    out["improvement_option"] = dict(
        what="수집 fetch 큐 맨 앞에 연구 유니버스 60종목을 넣어 5분마다 갱신(현재는 회전 27분 주기)",
        expected_lag_sec="<= 300 (회차 간격)",
        risk="회전 커버리지가 280→220종목/회차로 줄어 전체 풀 갱신 주기가 27→34분으로 늘어난다",
        status="제안(라이브 수집기 미적용) — 적용은 사용자 승인 후 별도 회차")
    return out


# ─────────────────────────────────────────── P1-7 다중검정 + 신규 OOS
def grid_family():
    spec = MC.HypothesisGenerator.SPECS["UP"]
    per_feat = len(spec["qs"])
    n_thr = len(spec["feats"]) * per_feat
    two = 0
    for a in range(n_thr):
        for b in range(a + 1, n_thr):
            if a // per_feat != b // per_feat:
                two += 1
    three = 0
    for a in range(n_thr):
        for b in range(a + 1, n_thr):
            for c in range(b + 1, n_thr):
                if len({a // per_feat, b // per_feat, c // per_feat}) == 3:
                    three += 1
    return dict(features=spec["feats"], quantiles=spec["qs"], thresholds=n_thr,
                two_condition=two, three_condition=three, total=two + three,
                alpha_per_cell=0.05 / (two + three),
                cells=("3 시장 × 3 지평 = 9 셀(각 셀 675 가설)"),
                pooled_family=9 * (two + three),
                alpha_pooled=0.05 / (9 * (two + three)))


def section_mt():
    fam = grid_family()
    out = dict(family=fam,
               overlap_across_cells=dict(
                   condition_templates="같은 특징·같은 분위수 조합이 시장·지평마다 반복된다(임계값만 DEV 분위수로 달라짐)",
                   duplicate_hypothesis_share="9셀 × 675 중 조건 템플릿은 675개 → 셀 간 중복 8/9",
                   recommendation="시장·지평을 하나의 family 로 보려면 α=0.05/6,075=8.23e-6, 셀 단위는 7.41e-5"),
               post_hoc_procedure=[
                   "1) DEV 구간에서만 675 가설을 만들고(문턱=DEV 분위수) Bonferroni α로 1차 필터",
                   "2) 표본·TP·리프트·비용후 순손익 게이트 통과 후보만 남긴다",
                   "3) **VAL 평가 전에** 후보 ID·조건·비용·평가방법·VAL/HOLD 날짜를 freeze 파일로 동결(해시 기록)",
                   "4) VAL 게이트(p<0.05 & 비용후>0)를 통과한 ID만 HOLD로 넘긴다(코드 assert)",
                   "5) HOLD 결과는 승격 근거가 아니라 관찰 기록 — 승격은 별도 OOS 규칙(oos_n≥30·oos_ev>0·pos_days≥1)만",
               ],
               oos=dict())
    # 동결 이후 신규 OOS: 11-20 22:23 이후 봉 (UP)
    now = int(dt.datetime.now(KST).timestamp())
    until = min(now, ASOF["UP"] + 24 * 3600) - 3600
    oos = {}
    for H in (30, 60):
        P, sp, days = panel("UP", H, since=ASOF["UP"], until=until)
        fd = HL.featdict(P, "UP")
        freeze = load(REPORTS / "freeze" / f"freeze_UP_H{H}_20261121.json")
        rec = dict(horizon=H, window=[kst(ASOF["UP"]), kst(until)],
                   rows=int(len(P["ts"])), events=int((P["lab"] == 1).sum()),
                   rules={})
        for name, cond in ((f"FROZEN_PRE_DEV_TOP", (max(freeze["candidates"], key=lambda c: -(c["dev"]["p"] or 0))["conditions"]
                                                     if freeze["candidates"] else None)),
                           ("PREV30_H60_HERO", [("ret60", ">=", 0.017114), ("vcontract", ">=", 1.27803)])):
            if not cond:
                rec["rules"][name] = dict(n=0, note="동결 후보 0건")
                continue
            m = mask_from(cond, fd, len(P["ts"]))
            sel = HL.select_fifo(m & (P["lab"] >= 0), P)
            rec["rules"][name] = stats(sel, P, P["lab"] >= 0, MC.FEE["UP"])
            rec["rules"][name]["cond"] = HL._fmt_cond(cond)
        z = (fd["z_vol"] >= 2.5) & (fd["ret5"] * 100 >= 1.0)
        rec["rules"]["ZVOL2.5"] = stats(HL.select_fifo(z & (P["lab"] >= 0), P), P, P["lab"] >= 0, MC.FEE["UP"])
        oos[f"H{H}"] = rec
    out["oos"] = oos
    out["oos_note"] = ("동결(2026-11-21 04:01) 이후 새로 쌓인 봉만 사용. 표본이 수 시간이라 "
                       "판정이 아니라 **신규 OOS 관측 기록**이다(승격 근거 아님).")
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--section", default="h60,kr,us,mt")
    a = ap.parse_args(argv)
    want = [x.strip() for x in a.section.split(",") if x.strip()]
    doc = dict(version="p1_analysis/1.0.0",
               generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
    if "h60" in want:
        print("h60...", flush=True); doc["up_h60"] = section_h60()
    if "kr" in want:
        print("kr...", flush=True); doc["kr_cost"] = section_kr()
    if "us" in want:
        print("us...", flush=True); doc["us_stale"] = section_us()
    if "mt" in want:
        print("mt...", flush=True); doc["multiple_testing"] = section_mt()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    os.replace(tmp, OUT)
    print("saved", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
