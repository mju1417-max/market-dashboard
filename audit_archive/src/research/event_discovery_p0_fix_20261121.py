#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/event_discovery_p0_fix_20261121.py — 사건중심 발견 P0-1~P0-4 · P1-1~P1-4 보완/재검증.

GPT 1차 독립 검증 의견서(#10019) 지적 대응. 기존 research/event_pattern_discovery_20261121.py 는
수정하지 않고(산출물 npz·json 재사용만), 이 스크립트에서 산식·모집단·시각·Fixed-decision 을 다시 계산한다.

단계
  p01  층화 Lift 산식 규명 + 9개 층 2×2 표 + Mantel–Haenszel OR/RR + 95%CI + 9개 후보 재판정
  p02  사건 모집단 통일표(고유 ID·이력·상한·군집·DEV/OOS·제외 사유) + 상한 전후 민감도 + 블록 부트스트랩·N_eff
  p03  8종 시각 분리 + breadth5_asof vs breadth5_oracle 실측 분리
  p04  Fixed-decision 데이터셋(5분 격자) 구축 + 사건중심 대비 특징 생존 비교
  p1   P1-1 층화 AUC 부트스트랩 CI·시험 수, P1-2 특징 민감도·증분, P1-3 전체시장 기저율 경제성
  report/telegram

무결성
  · 운영 DB mode=ro 읽기 전용, 다른 트랙·예약 액션 파일 무수정.
  · 쓰기는 research/.eventdisc_p0_20261121/ 중간 산출물 + evaluation_summaries/reports/test_results.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
SA = Path("<WORKSPACE>/scheduled-actions")
sys.path.insert(0, str(RES))

from market_common import SessionCalendar                      # noqa: E402

SRC = RES / ".eventdisc_20261121"
SCR = RES / ".eventdisc_p0_20261121"
SCR.mkdir(exist_ok=True)
OUT_JSON = RES / "evaluation_summaries" / "gpt_event_discovery_v2_20261121.json"
OUT_MD = RES / "reports" / "gpt_event_discovery_v2_report_20261121.md"
VER_JSON = RES / "test_results" / "verify_event_discovery_v2_20261121.json"
KST = dt.timezone(dt.timedelta(hours=9))
VERSION = "eventdisc-p0fix/2.0.0"
MARKETS_TODO = ["UP", "KR", "US"]

WS_LIST = (5, 15, 30, 60, 120)
THR = 0.05
HIST_REQ = 60
CAP = 5

MARKETS = {
    "UP": dict(db=SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
               col="market", tsx="cast(strftime('%s',ts_utc) as integer)",
               floor=10.0, unit="KRW", fee=0.0005, slip=0.0010, tick=None),
    "KR": dict(db=SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
               col="symbol", tsx="ts_utc", floor=1000.0, unit="KRW",
               fee=0.00015 + 0.0002, slip=0.0015, tick="kr"),
    "US": dict(db=SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
               col="symbol", tsx="ts_utc", floor=1.0, unit="USD",
               fee=0.0, slip=0.0015, tick="us"),
}

FEATS = [
    "ret5", "ret15", "ret30", "ret60", "ret120",
    "low_rise15", "high_prox60", "dist_high120", "range_pos60",
    "tv_ratio5", "tv_accel", "tv_persist15", "vol_z5", "tv_share15",
    "n2_price_per_tv", "atr_ratio5_60", "atr_expand5",
    "clv_w15", "buy_press10", "up_frac10",
    "rel_str60", "breadth5",
    "lead_min", "log_tv60", "gap_open", "r1_sum5",
]
FIDX = {n: k for k, n in enumerate(FEATS)}
DIAG = ["bars60", "atr60_pct", "span60_min"]
LEVEL_FEATS = ("ret5", "ret15", "ret30", "ret60", "high_prox60", "dist_high120", "range_pos60")
DETECTORS = ("ACCEL", "ZVOL2.5", "S1_3XVOL", "VCP_SQUEEZE", "GEN3_DIP", "P1_THINBOOK", "GEN16_ATR")
TRIGGERS = ("ACCEL", "ZVOL2.5", "S1_3XVOL", "GEN16_ATR")


# ════════════════════════════════════════════════ 공통
def _ro(path) -> sqlite3.Connection:
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    c.execute("PRAGMA busy_timeout=30000")
    return c


def load_rows(mkt: str) -> dict:
    d = np.load(SRC / f"{mkt}_rows.npz", allow_pickle=True)
    out = {k: d[k] for k in d.files}
    out["days"] = [str(x) for x in d["days"]]
    out["symbols"] = [str(x) for x in d["symbols"]]
    out["stats"] = json.loads(str(d["stats"]))
    return out


def load_scan(mkt: str) -> dict:
    d = np.load(SRC / f"{mkt}_scan.npz", allow_pickle=True)
    return {k: d[k] for k in d.files}


def split_of(dayk, days, dev_frac=0.65):
    cut = int(round(len(days) * dev_frac))
    dev = set(days[:cut])
    sp = np.array([0 if days[k] in dev else 1 for k in dayk], np.int8)
    return sp, sorted(dev), sorted(days[cut:])


def cap_keep(role, sid, dayk, ev, cap=CAP):
    """분석 스크립트와 동일한 종목·날짜당 사건 상한(등장 순) — 대조군은 같은 event_id 기준 동반 제거."""
    is_ev = role == 0
    keep = np.ones(len(role), bool)
    cnt, dropped = {}, {}
    for r in np.flatnonzero(is_ev):
        key = (int(sid[r]), int(dayk[r]))
        if cnt.get(key, 0) >= cap:
            keep[r] = False
            dropped.setdefault(key, []).append(int(ev[r]))
        else:
            cnt[key] = cnt.get(key, 0) + 1
    ev_ok = np.zeros(int(ev.max()) + 1 if len(ev) else 1, bool)
    ev_ok[ev[is_ev & keep]] = True
    keep &= np.where(is_ev, True, ev_ok[ev])
    return keep, dropped


def sel_dev_oos(split, mask, w=0):
    return mask & (split == 0), mask & (split == 1)


# ════════════════════════════════════════════════ 층화 2×2 · Mantel–Haenszel
def two_by_two(flags_e, flags_c, strata_e, strata_c, nstrata=9):
    """층별 2×2 표. a=점화 사건, b=미점화 사건, c=점화 대조군, d=미점화 대조군."""
    tabs = []
    for s in range(nstrata):
        me = strata_e == s
        mc = strata_c == s
        ne, nc = int(me.sum()), int(mc.sum())
        if ne == 0 or nc == 0:
            tabs.append(dict(stratum=s, n_event=ne, n_ctrl=nc, a=0, b=0, c=0, d=0,
                             event_rate=None, ctrl_rate=None, or_=None))
            continue
        a = int(flags_e[me].sum()); b = ne - a
        c_ = int(flags_c[mc].sum()); d = nc - c_
        tabs.append(dict(stratum=s, n_event=ne, n_ctrl=nc, a=a, b=b, c=c_, d=d,
                         event_rate=round(a / ne, 4), ctrl_rate=round(c_ / nc, 4),
                         or_=(round((a * d) / (b * c_), 4) if b * c_ else None)))
    return tabs


def mh_or(tabs):
    """Mantel–Haenszel 승산비 + Robins–Breslow–Greenland 95% CI."""
    R = S = P = Q = 0.0
    vR = vRS = vS = 0.0
    used = 0
    for t in tabs:
        n = t["a"] + t["b"] + t["c"] + t["d"]
        if n == 0:
            continue
        a, b, c_, d = t["a"], t["b"], t["c"], t["d"]
        R += a * d / n
        S += b * c_ / n
        P += (a + d) / n
        Q += (b + c_) / n
        vR += (a + d) * a * d / (n * n)
        vRS += (a + d) * b * c_ / (n * n)
        vS += (b + c_) * b * c_ / (n * n)
        used += 1
    if R <= 0 or S <= 0:
        return dict(or_mh=(float("inf") if S == 0 and R > 0 else None), ci95=None, strata_used=used,
                    R=round(R, 4), S=round(S, 4))
    or_ = R / S
    var = vR / (2 * R * R) + vRS / (2 * R * S) + vS / (2 * S * S)
    se = math.sqrt(max(var, 0.0))
    return dict(or_mh=round(float(or_), 4),
                ci95=[round(float(math.exp(math.log(or_) - 1.96 * se)), 4),
                      round(float(math.exp(math.log(or_) + 1.96 * se)), 4)],
                se_log=round(float(se), 5), strata_used=used,
                R=round(R, 4), S=round(S, 4))


def mh_rr(tabs):
    """Mantel–Haenszel 위험비(사건 점화율 ÷ 대조군 점화율, 층 가중) + Greenland–Robins 95% CI.

    Var(ln RR_MH) = Σ[(n1·n0·(a+c) − a·c·n)/n²] / (R·S),  R=Σa·n0/n, S=Σc·n1/n
    """
    R = S = 0.0
    vsum = 0.0
    for t in tabs:
        n = t["a"] + t["b"] + t["c"] + t["d"]
        if n == 0:
            continue
        a, b, c_, d = t["a"], t["b"], t["c"], t["d"]
        n1 = a + b
        n0 = c_ + d
        R += a * n0 / n
        S += c_ * n1 / n
        vsum += (n1 * n0 * (a + c_) - a * c_ * n) / (n * n)
    if R <= 0 or S <= 0:
        return dict(rr_mh=None, rr_ci95=None)
    rr = R / S
    var = vsum / (R * S)
    se = math.sqrt(max(var, 0.0))
    return dict(rr_mh=round(float(rr), 4),
                rr_ci95=[round(float(math.exp(math.log(rr) - 1.96 * se)), 4),
                         round(float(math.exp(math.log(rr) + 1.96 * se)), 4)],
                rr_se_log=round(float(se), 5))


def smr_control(flags_e, flags_c, strata_e, strata_c, nstrata=9):
    """기존 스크립트의 'adj_lift' 재현: Σ n_c·p_e 대비 관측 점화 대조군 수 = O/E.

    수학적 정체: 1/adj = Σ n_c·p_e / Σ n_c·p_c = 대조군 층 가중으로 표준화한 점화율 비(RR_std).
    즉 adj 는 표준화 위험비의 '역수'이며, 값이 클수록 사건 점화율이 낮다(=역방향).
    """
    exp = 0.0
    obs = 0
    for s in range(nstrata):
        me = strata_e == s
        mc = strata_c == s
        if me.sum() == 0 or mc.sum() == 0:
            continue
        pe = float(flags_e[me].mean())
        exp += int(mc.sum()) * pe
        obs += int(flags_c[mc].sum())
    adj = (obs / exp) if exp > 0 else None
    return dict(observed_ctrl_flags=obs, expected_ctrl_flags=round(exp, 2),
                adj_old=(round(adj, 3) if adj else None),
                inverse_std_rr=(round(1.0 / adj, 4) if adj else None))


def strata_of(X, rows_e, rows_c, qr, ql):
    """DEV에서 정한 ret5×log_tv60 3×3 층."""
    def f(rows):
        r = X[rows, FIDX["ret5"]]
        l = X[rows, FIDX["log_tv60"]]
        s = (np.digitize(r, qr) * 3 + np.digitize(l, ql)).astype(np.int64)
        s[~np.isfinite(r) | ~np.isfinite(l)] = -1
        return s
    return f(rows_e), f(rows_c)


def strata_quantiles(X, rows_e, rows_c):
    base = np.concatenate([rows_e, rows_c])
    r = X[base, FIDX["ret5"]]
    l = X[base, FIDX["log_tv60"]]
    return (np.nanquantile(r, [1 / 3, 2 / 3]), np.nanquantile(l, [1 / 3, 2 / 3]))


def cond_mask(X, rows, conds):
    m = np.ones(len(rows), bool)
    for c in conds:
        v = X[rows, FIDX[c["feature"]]]
        if c["op"] == ">=":
            m &= np.nan_to_num(v, nan=-9e9) >= c["thr"]
        else:
            m &= np.nan_to_num(v, nan=9e9) <= c["thr"]
    return m


def judge(st):
    """사전 등록 판정 규칙(이 스크립트에서 계산 전에 고정).

    양성 생존: MH OR CI 하한 > 1 이고 MH RR > 1
    역방향  : MH OR CI 상한 < 1
    판정불가: 그 외(CI가 1 포함)
    """
    or_ = st["or_mh"]
    ci = st["ci95"]
    rr = st["rr_mh"]
    if or_ is None or ci is None:
        return "판정불가"
    if ci[0] > 1 and rr is not None and rr > 1:
        return "양성 생존"
    if ci[1] < 1:
        return "역방향"
    return "판정불가"


# ════════════════════════════════════════════════ P0-1
def stage_p01(verbose=True) -> dict:
    out = dict(stage="P0-1", version=VERSION,
               method="ret5×log_tv60 DEV 3×3 9층 · Mantel–Haenszel OR(RBG 95%CI) · MH RR(Greenland–Robins) · "
                      "층별 2×2 표 · 기존 adj_lift는 O/E(대조군 SMR)로 역수 정의임을 증명",
               formula_audit={}, markets={}, all_candidates=[])
    # 기존 산식 문헌·코드 대조
    out["formula_audit"] = dict(
        old_code_path="research/event_pattern_discovery_20261121.py:1328-1349 strat_stats()",
        old_definition=("expected_ctrl_flags = Σ_s n_ctrl,s · p_event,s, "
                        "observed_ctrl_flags = Σ_s flag_ctrl,s, adj_lift = observed/expected"),
        algebraic_identity=("adj_lift = Σ_s n_c,s·p_c,s / Σ_s n_c,s·p_event,s = 1 / RR_std(control-standardized) — "
                            "표준화 위험비의 역수. 사건 점화율이 높을수록 adj_lift 는 '작아진다'."),
        direction=("역방향. 기존 코드는 adj_lift ≥ 1.15 를 생존 조건으로 썼으므로 실제로는 "
                   "RR_std ≤ 0.87(사건이 대조군보다 덜 점화)인 후보를 고른 것과 같다."),
        not_mh="Mantel–Haenszel 추정량도 아니고 분산·신뢰구간이 없어 판정 통계량으로 쓸 수 없다.")

    for mkt in MARKETS:
        rows = load_rows(mkt)
        X, role, ev, W, sid, dayk = rows["X"], rows["role"], rows["ev"], rows["W"], rows["sid"], rows["dayk"]
        days = rows["days"]
        split, dev_days, oos_days = split_of(dayk, days)
        keep, _ = cap_keep(role, sid, dayk, ev)
        mk = dict(dev_days=dev_days, oos_days=oos_days, windows={}, candidates=[])
        for Wk in (5, 30, 60):
            hp = json.loads((SRC / f"{mkt}_hypo_W{Wk}.json").read_text(encoding="utf-8"))
            hits = hp.get("hits", [])
            if not hits:
                continue
            em_all = (role == 0) & (W == Wk)
            cm_all = (role == 2) & (W == Wk)
            em = em_all & keep
            cm = cm_all & keep
            qr, ql = strata_quantiles(X, np.flatnonzero(em & (split == 0)), np.flatnonzero(cm & (split == 0)))
            win = dict(n_event_capped=int(em.sum()), n_ctrl_capped=int(cm.sum()),
                       n_event_uncapped=int(em_all.sum()), n_ctrl_uncapped=int(cm_all.sum()),
                       hypotheses=[])
            for h in hits:
                rec = dict(market=mkt, window=Wk, label=h["label"], conditions=h["conditions"],
                           old_verdict=h.get("verdict"), old_oos_adj=(h.get("oos", {}).get("adj") or {}).get("adj_lift"),
                           old_oos_lift=h.get("oos", {}).get("lift"))
                for pop, e_mask, c_mask in (("capped", em, cm), ("uncapped", em_all, cm_all)):
                    part = dict()
                    for tag, sp_v in (("dev", 0), ("oos", 1)):
                        re_r = np.flatnonzero(e_mask & (split == sp_v))
                        rc_r = np.flatnonzero(c_mask & (split == sp_v))
                        fe = cond_mask(X, re_r, h["conditions"])
                        fc = cond_mask(X, rc_r, h["conditions"])
                        se, sc = strata_of(X, re_r, rc_r, qr, ql)
                        tabs = two_by_two(fe, fc, se, sc)
                        st = dict(n_event=len(re_r), n_ctrl=len(rc_r),
                                  n_flag_event=int(fe.sum()), n_flag_ctrl=int(fc.sum()))
                        st.update(crude_event_rate=round(float(fe.mean()), 4) if len(fe) else None,
                                  crude_ctrl_rate=round(float(fc.mean()), 4) if len(fc) else None)
                        st["crude_lift"] = (round(st["crude_event_rate"] / st["crude_ctrl_rate"], 3)
                                            if st["crude_ctrl_rate"] else None)
                        st.update(mh_or(tabs))
                        st.update(mh_rr(tabs))
                        st["smr_old"] = smr_control(fe, fc, se, sc)
                        st["strata"] = tabs
                        st["verdict"] = judge(st)
                        part[tag] = st
                    rec[pop] = part
                # 유동성 단독 층(과보정 점검): log_tv60 10분위
                re_r = np.flatnonzero(em & (split == 1))
                rc_r = np.flatnonzero(cm & (split == 1))
                fe = cond_mask(X, re_r, h["conditions"]); fc = cond_mask(X, rc_r, h["conditions"])
                liq = np.nanquantile(np.concatenate([X[re_r, FIDX["log_tv60"]], X[rc_r, FIDX["log_tv60"]]]),
                                     np.linspace(0, 1, 11)[1:-1])
                se = np.digitize(X[re_r, FIDX["log_tv60"]], liq)
                sc = np.digitize(X[rc_r, FIDX["log_tv60"]], liq)
                tabs10 = two_by_two(fe, fc, se, sc, nstrata=10)
                liqst = dict(mh_or(tabs10)); liqst.update(mh_rr(tabs10)); liqst["verdict"] = judge(liqst)
                rec["oos_liquidity_only_strata"] = liqst
                rec["rejudged_verdict"] = rec["capped"]["oos"]["verdict"]
                rec["old_to_new"] = (f"{h.get('verdict')} → {rec['rejudged_verdict']}")
                win["hypotheses"].append(rec)
                mk["candidates"].append(rec)
            mk["windows"][str(Wk)] = win
        out["markets"][mkt] = mk
        out["all_candidates"].extend(mk["candidates"])
        if verbose:
            for c in mk["candidates"]:
                o = c["capped"]["oos"]
                print(f"[p01 {mkt} W{c['window']}] {c['label']} old={c['old_verdict']}"
                      f"(adj {c['old_oos_adj']}) → MH OR {o['or_mh']} CI{o['ci95']} RR {o['rr_mh']} "
                      f"심판={o['verdict']} / 액면 lift {o['crude_lift']}", file=sys.stderr, flush=True)
    # 요약 집계
    out["summary"] = dict(
        n_candidates=len(out["all_candidates"]),
        old_survivors=[c["label"] for c in out["all_candidates"] if c["old_verdict"] == "OOS 생존"],
        new_survivors=[f"{c['market']}W{c['window']}:{c['label']}" for c in out["all_candidates"]
                       if c["rejudged_verdict"] == "양성 생존"],
        new_reverse=[f"{c['market']}W{c['window']}:{c['label']}" for c in out["all_candidates"]
                     if c["rejudged_verdict"] == "역방향"],
        new_inconclusive=[f"{c['market']}W{c['window']}:{c['label']}" for c in out["all_candidates"]
                          if c["rejudged_verdict"] == "판정불가"])
    (SCR / "p01.json").write_text(json.dumps(out, ensure_ascii=False, indent=1,
                                             default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
                                  encoding="utf-8")
    return out


# ════════════════════════════════════════════════ P0-2
def block_bootstrap_log_or(X, rows_e, rows_c, conds, qr, ql, sid, dayk, B=400, seed=20261121):
    """날짜·종목 블록 부트스트랩으로 MH log OR 표본분포 → CI·설계효과·N_eff."""
    rng = np.random.default_rng(seed)
    fe_all = cond_mask(X, rows_e, conds); fc_all = cond_mask(X, rows_c, conds)
    se, sc = strata_of(X, rows_e, rows_c, qr, ql)
    # 클러스터 = (종목, 날짜)
    cl_e = np.array([f"{sid[r]}|{dayk[r]}" for r in rows_e]); cl_c = np.array([f"{sid[r]}|{dayk[r]}" for r in rows_c])
    sids_e = sid[rows_e]; sids_c = sid[rows_c]; dk_e = dayk[rows_e]; dk_c = dayk[rows_c]

    def log_or_of(idx_e, idx_c):
        tabs = two_by_two(fe_all[idx_e], fc_all[idx_c], se[idx_e], sc[idx_c])
        st = mh_or(tabs)
        return (math.log(st["or_mh"]) if st.get("or_mh") and st["or_mh"] > 0 else None), st

    base, base_st = log_or_of(np.arange(len(rows_e)), np.arange(len(rows_c)))
    out = dict(point_or=(base_st.get("or_mh")), point_ci=base_st.get("ci95"),
               iid_se_log=(base_st.get("se_log")))
    if base is None:
        out["note"] = "점추정 불가(빈 층)"
        return out
    # (1) 날짜 블록
    day_vals = np.array(sorted(set(dk_e.tolist()) | set(dk_c.tolist())))
    draws = []
    for _ in range(B):
        pick = rng.choice(day_vals, size=len(day_vals), replace=True)
        # 날짜 재표본: 각 뽑힌 날짜의 행을 그대로(중복 허용)
        idx_e = np.concatenate([np.flatnonzero(dk_e == dv) for dv in pick]) if len(dk_e) else np.array([], int)
        idx_c = np.concatenate([np.flatnonzero(dk_c == dv) for dv in pick]) if len(dk_c) else np.array([], int)
        if len(idx_e) < 10 or len(idx_c) < 10:
            continue
        v, _ = log_or_of(idx_e, idx_c)
        if v is not None:
            draws.append(v)
    draws = np.array(draws)
    out["day_block"] = dict(B=len(draws),
                            ci95=[round(float(math.exp(np.quantile(draws, 0.025))), 4),
                                  round(float(math.exp(np.quantile(draws, 0.975))), 4)] if len(draws) else None,
                            se_log=round(float(draws.std(ddof=1)), 5) if len(draws) > 2 else None,
                            share_or_gt_1=round(float((draws > 0).mean()), 3) if len(draws) else None)
    # (2) 종목 블록
    sym_vals = np.array(sorted(set(sids_e.tolist()) | set(sids_c.tolist())))
    draws_s = []
    for _ in range(B):
        pick = rng.choice(sym_vals, size=len(sym_vals), replace=True)
        idx_e = np.concatenate([np.flatnonzero(sids_e == sv) for sv in pick]) if len(sids_e) else np.array([], int)
        idx_c = np.concatenate([np.flatnonzero(sids_c == sv) for sv in pick]) if len(sids_c) else np.array([], int)
        if len(idx_e) < 10 or len(idx_c) < 10:
            continue
        v, _ = log_or_of(idx_e, idx_c)
        if v is not None:
            draws_s.append(v)
    draws_s = np.array(draws_s)
    out["symbol_block"] = dict(B=len(draws_s),
                               ci95=[round(float(math.exp(np.quantile(draws_s, 0.025))), 4),
                                     round(float(math.exp(np.quantile(draws_s, 0.975))), 4)] if len(draws_s) else None,
                               se_log=round(float(draws_s.std(ddof=1)), 5) if len(draws_s) > 2 else None,
                               share_or_gt_1=round(float((draws_s > 0).mean()), 3) if len(draws_s) else None)
    # (3) 이중(날짜×종목) 블록 — 두 축을 동시에 재표본
    draws_2 = []
    for _ in range(max(B // 2, 100)):
        pd_ = rng.choice(day_vals, size=len(day_vals), replace=True)
        ps_ = rng.choice(sym_vals, size=len(sym_vals), replace=True)
        setd = set(pd_.tolist()); sets = set(ps_.tolist())
        idx_e = np.flatnonzero(np.array([(d in setd) and (s in sets) for d, s in zip(dk_e, sids_e)]))
        idx_c = np.flatnonzero(np.array([(d in setd) and (s in sets) for d, s in zip(dk_c, sids_c)]))
        if len(idx_e) < 10 or len(idx_c) < 10:
            continue
        v, _ = log_or_of(idx_e, idx_c)
        if v is not None:
            draws_2.append(v)
    draws_2 = np.array(draws_2)
    out["two_way_block"] = dict(B=len(draws_2),
                                ci95=[round(float(math.exp(np.quantile(draws_2, 0.025))), 4),
                                      round(float(math.exp(np.quantile(draws_2, 0.975))), 4)] if len(draws_2) else None,
                                se_log=round(float(draws_2.std(ddof=1)), 5) if len(draws_2) > 2 else None,
                                share_or_gt_1=round(float((draws_2 > 0).mean()), 3) if len(draws_2) else None)
    # 유효 독립 표본: deff = var_cluster / var_iid, N_eff = N / deff (보수적으로 두 블록 중 큰 SE 사용)
    se_iid = base_st.get("se_log")
    se_cl = max([x for x in (out["day_block"].get("se_log"), out["symbol_block"].get("se_log"),
                             out["two_way_block"].get("se_log")) if x], default=None)
    n_total = len(rows_e) + len(rows_c)
    if se_iid and se_cl:
        deff = (se_cl / se_iid) ** 2
        out["design_effect"] = dict(se_iid_log=se_iid, se_cluster_log=se_cl, deff=round(float(deff), 3),
                                    n_total=n_total, n_eff=round(float(n_total / deff), 1))
    out["n_clusters"] = dict(symbol_day=int(len(set(zip(sids_e.tolist(), dk_e.tolist())) |
                                            set(zip(sids_c.tolist(), dk_c.tolist())))),
                             symbols=int(len(sym_vals)), days=int(len(day_vals)))
    return out


def stage_p02(verbose=True) -> dict:
    out = dict(stage="P0-2", version=VERSION,
               method="고유 사건 ID(market:symbol:ts) 기준 단계별 모집단 표 · 상한 전후 MH 재판정 · "
                      "날짜/종목/이중 블록 부트스트랩(B=400) · deff·N_eff", markets={})
    for mkt in MARKETS:
        rows = load_rows(mkt); sc = load_scan(mkt)
        X, role, ev, W, sid, dayk = rows["X"], rows["role"], rows["ev"], rows["W"], rows["sid"], rows["dayk"]
        ts_rows = rows["ts"]; days = rows["days"]; syms = rows["symbols"]
        split, dev_days, oos_days = split_of(dayk, days)
        keep, dropped = cap_keep(role, sid, dayk, ev)
        stats = rows["stats"]
        extracted = {}
        for s in stats:
            for Wk, v in s.get("events", {}).items():
                if not str(Wk).endswith("h60"):
                    extracted[int(Wk)] = extracted.get(int(Wk), 0) + int(v)
        mk = dict(days=days, dev_days=dev_days, oos_days=oos_days,
                  symbols_total=len(syms), symbols_with_bars=int(sum(1 for s in stats if s.get("bars", 0) > 0)),
                  windows={}, excluded={})
        for Wk in WS_LIST:
            em_all = (role == 0) & (W == Wk)
            em = em_all & keep
            cm_all = (role == 2) & (W == Wk)
            cm = cm_all & keep
            ev_ids = [f"{mkt}:{syms[int(sid[r])]}:{int(ts_rows[r])}" for r in np.flatnonzero(em)]
            no_hist = int(extracted.get(Wk, 0)) - int(em_all.sum())
            cap_drop = int(em_all.sum()) - int(em.sum())
            cl = json.loads((SRC / f"{mkt}_cluster_W{Wk}.json").read_text(encoding="utf-8")) \
                if (SRC / f"{mkt}_cluster_W{Wk}.json").exists() else {}
            mk["windows"][str(Wk)] = dict(
                extracted_total=int(extracted.get(Wk, 0)),
                no_60min_history=no_hist,
                with_history=int(em_all.sum()),
                dropped_by_cap=cap_drop,
                capped_analysis=int(em.sum()),
                cluster_used=(int(cl.get("n_events", 0)) if isinstance(cl, dict) else None) or int(em_all.sum()),
                hypo_used=int(em_all.sum()),
                dev_oos=dict(feature_population=dict(dev=int((em & (split == 0)).sum()), oos=int((em & (split == 1)).sum())),
                             hypo_population=dict(dev=int((em_all & (split == 0)).sum()), oos=int((em_all & (split == 1)).sum())),
                             capped=dict(dev=int((em & (split == 0)).sum()), oos=int((em & (split == 1)).sum()))),
                ctrlB=dict(uncapped=int(cm_all.sum()), capped=int(cm.sum())),
                unique_ids=len(set(ev_ids)),
                sym_day_clusters=int(len(set((int(sid[r]), int(dayk[r])) for r in np.flatnonzero(em)))),
                max_events_per_sym_day=int(max([sum(1 for r in np.flatnonzero(em) if (int(sid[r]), int(dayk[r])) == k)
                                                for k in set((int(sid[r]), int(dayk[r])) for r in np.flatnonzero(em))] or [0])),
                event_id_sample=ev_ids[:5])
            # 제외 사유 상세(상한)
            ex = []
            for (ss, dd), evs in list(dropped.items())[:200]:
                ex.append(dict(symbol=syms[int(ss)], day=(days[int(dd)] if 0 <= int(dd) < len(days) else None),
                               dropped_events=len(evs)))
            ex.sort(key=lambda r: -r["dropped_events"])
            mk["excluded"][str(Wk)] = dict(by_cap_top20=ex[:20], by_cap_total=cap_drop, by_no_history=no_hist)
        # 상한 전후 가설 민감도 + 부트스트랩
        mk["sensitivity"] = []
        for Wk in (5, 30, 60):
            hp = json.loads((SRC / f"{mkt}_hypo_W{Wk}.json").read_text(encoding="utf-8"))
            for h in hp.get("hits", []):
                em_all = (role == 0) & (W == Wk); cm_all = (role == 2) & (W == Wk)
                em = em_all & keep; cm = cm_all & keep
                qr, ql = strata_quantiles(X, np.flatnonzero(em & (split == 0)), np.flatnonzero(cm & (split == 0)))
                rec = dict(window=Wk, label=h["label"], conditions=h["conditions"], pop={})
                for pop, em_, cm_ in (("uncapped", em_all, cm_all), ("capped", em, cm)):
                    ee = np.flatnonzero(em_ & (split == 1)); cc = np.flatnonzero(cm_ & (split == 1))
                    fe = cond_mask(X, ee, h["conditions"]); fc = cond_mask(X, cc, h["conditions"])
                    se, sc_ = strata_of(X, ee, cc, qr, ql)
                    st = dict(n_event=len(ee), n_ctrl=len(cc), n_flag_event=int(fe.sum()), n_flag_ctrl=int(fc.sum()))
                    st.update(mh_or(two_by_two(fe, fc, se, sc_)))
                    st.update(mh_rr(two_by_two(fe, fc, se, sc_)))
                    st["verdict"] = judge(st)
                    rec["pop"][pop] = st
                rec["same_verdict"] = rec["pop"]["uncapped"]["verdict"] == rec["pop"]["capped"]["verdict"]
                # 부트스트랩은 상한 적용(특징량 모집단과 동일) OOS 에서
                ee = np.flatnonzero(em & (split == 1)); cc = np.flatnonzero(cm & (split == 1))
                rec["bootstrap_capped_oos"] = block_bootstrap_log_or(X, ee, cc, h["conditions"], qr, ql, sid, dayk)
                mk["sensitivity"].append(rec)
                if verbose:
                    print(f"[p02 {mkt} W{Wk}] {h['label']} uncapped={rec['pop']['uncapped']['verdict']} "
                          f"OR{rec['pop']['uncapped']['or_mh']} / capped={rec['pop']['capped']['verdict']} "
                          f"OR{rec['pop']['capped']['or_mh']} / N_eff "
                          f"{rec['bootstrap_capped_oos'].get('design_effect', {}).get('n_eff')}",
                          file=sys.stderr, flush=True)
        out["markets"][mkt] = mk
    (SCR / "p02.json").write_text(json.dumps(out, ensure_ascii=False, indent=1,
                                             default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
                                  encoding="utf-8")
    return out


# ════════════════════════════════════════════════ P0-3
def receipt_latency(mkt: str, limit_symbols: int = 400) -> dict:
    """bar_receipts 로 실제 수신 지연 실측(오늘 구간만 존재)."""
    cfg = MARKETS[mkt]
    con = _ro(cfg["db"])
    col = cfg["col"]
    n = con.execute("select count(*) from bar_receipts").fetchone()[0]
    if not n:
        con.close()
        return dict(available=False, rows=0)
    rows = con.execute("select bar_ts, received_at from bar_receipts").fetchall()
    con.close()
    a = np.array(rows, dtype=np.float64)
    close = a[:, 0] + 60.0
    lag = a[:, 1] - close
    # 백필(과거 봉을 한꺼번에 받은 기록)은 증분 수집 지연이 아니다 — 30분 초과는 따로 센다.
    inc = lag[(lag >= -5) & (lag <= 1800)]
    base = inc if len(inc) else lag
    return dict(available=True, rows=int(n), incremental_rows=int(len(inc)),
                backfill_share=round(float((lag > 1800).mean()), 4),
                lag_sec=dict(p10=round(float(np.quantile(base, 0.10)), 1),
                             median=round(float(np.median(base)), 1),
                             p90=round(float(np.quantile(base, 0.90)), 1),
                             share_over_60s=round(float((base > 60).mean()), 3),
                             share_over_180s=round(float((base > 180).mean()), 3)),
                note="lag = received_at − (bar_start+60s). 30분 초과는 백필로 보고 제외했다.",
                window=dict(first=int(a[:, 1].min()), last=int(a[:, 1].max())))


def _symbol_receipt_lag(con, cfg, sym):
    """한 종목의 수신 지연(초, 봉 종료 대비) 배열."""
    try:
        a = np.array(con.execute(f"select bar_ts, received_at from bar_receipts where {cfg['col']}=?",
                                 (sym,)).fetchall(), dtype=np.float64)
    except Exception:
        return None
    if not len(a):
        return None
    lag = a[:, 1] - a[:, 0] - 60.0
    inc = lag[(lag >= -5) & (lag <= 1800)]
    return inc if len(inc) else None


def breadth_asof_vs_oracle(mkt: str, latency_sec: int = 300, min_syms: int = 8) -> dict:
    """수신기록이 있는 구간에서 breadth5_asof 를 직접 재계산해 oracle 과 비교한다.

    oracle = 사후 전체 DB 로 같은 분 +2% 종목 수(미래 수신 정보 포함).
    asof   = 그 분의 봉과 5분 전 봉이 **판단시각(분 종료+latency)까지 실제 도착한** 종목만으로 센 수.
    """
    cfg = MARKETS[mkt]
    col, tsx = cfg["col"], cfg["tsx"]
    con = _ro(cfg["db"])
    n = con.execute("select count(*) from bar_receipts").fetchone()[0]
    if not n:
        con.close()
        return dict(available=False,
                    reason="bar_receipts 가 비어 있음 — 수집기가 수신시각을 기록하지 않아 과거 구간 asof 재계산 불가")
    lo, hi = con.execute("select min(received_at), max(received_at) from bar_receipts").fetchone()
    lo, hi = int(lo), int(hi)
    bars = con.execute(f"select {col}, {tsx}, close from candles_1m "
                       f"where {tsx} between ? and ? and close>0", (lo - 900, hi + 60)).fetchall()
    rc = con.execute(f"select {col}, bar_ts, received_at from bar_receipts "
                     f"where bar_ts between ? and ?", (lo - 900, hi)).fetchall()
    con.close()
    sym_idx, by_sym = {}, {}
    for s, t, c_ in bars:
        k = sym_idx.setdefault(s, len(sym_idx))
        by_sym.setdefault(k, []).append((int(t), float(c_)))
    rcv = {}
    for s, bt, ra in rc:
        k = sym_idx.get(s)
        if k is None:
            continue
        key = (k, int(bt))
        if key not in rcv or ra < rcv[key]:
            rcv[key] = int(ra)
    if not by_sym:
        return dict(available=False, reason="수신기록 구간에 봉이 없음")
    series = {}
    for k, v in by_sym.items():
        v.sort()
        a = np.array(v, dtype=np.float64)
        series[k] = dict(ts=a[:, 0].astype(np.int64), c=a[:, 1])
    pos_of = {}
    for k, d in series.items():
        j = np.searchsorted(d["ts"], d["ts"] - 300, "right") - 1
        ok = j >= 0
        r = np.full(len(d["ts"]), np.nan)
        r[ok] = d["c"][ok] / d["c"][np.clip(j, 0, len(d["ts"]) - 1)][ok] - 1.0
        d["ret5"] = r
        pos_of[k] = {int(t): i for i, t in enumerate(d["ts"])}
    minutes = sorted({int(t) for d in series.values() for t in d["ts"] if lo <= int(t) <= hi - 60})
    pairs = []
    for m in minutes:
        ora = aso = 0
        seen = 0
        for k, d in series.items():
            i = pos_of[k].get(m)
            if i is None:
                continue
            seen += 1
            v = d["ret5"][i]
            if not np.isfinite(v):
                continue
            hit = v >= 0.02
            if hit:
                ora += 1
            r1 = rcv.get((k, m))
            r0 = rcv.get((k, m - 300))
            decision = m + 60 + latency_sec
            if hit and r1 is not None and r0 is not None and r1 <= decision and r0 <= decision:
                aso += 1
        if seen >= min_syms:
            pairs.append((m, ora, aso, seen))
    if not pairs:
        return dict(available=False, reason="비교 가능한 분이 없음")
    a = np.array(pairs, dtype=np.float64)
    ora, aso, seen = a[:, 1], a[:, 2], a[:, 3]
    return dict(available=True, latency_sec=latency_sec,
                window=dict(first=int(a[0, 0]), last=int(a[-1, 0]), minutes=int(len(a)),
                            kst_first=dt.datetime.fromtimestamp(int(a[0, 0]), KST).strftime("%Y-%m-%d %H:%M"),
                            kst_last=dt.datetime.fromtimestamp(int(a[-1, 0]), KST).strftime("%Y-%m-%d %H:%M")),
                symbols_with_receipts=int(len(rcv) and len({k for k, _ in rcv})),
                symbols_in_window=int(len(series)),
                mean_symbols_seen=round(float(seen.mean()), 1),
                oracle=dict(mean=round(float(ora.mean()), 3), median=float(np.median(ora)),
                            p90=round(float(np.quantile(ora, 0.9)), 3), total=int(ora.sum())),
                asof=dict(mean=round(float(aso.mean()), 3), median=float(np.median(aso)),
                          p90=round(float(np.quantile(aso, 0.9)), 3), total=int(aso.sum())),
                asof_over_oracle=round(float(aso.sum() / ora.sum()), 4) if ora.sum() else None,
                share_minutes_equal=round(float((aso == ora).mean()), 3),
                share_minutes_asof_lt_oracle=round(float((aso < ora).mean()), 3),
                note=("수신기록이 있는 구간에서만 잰 실측이다. asof 는 '그 분 봉과 5분 전 봉이 판단시각까지 도착'한 "
                      "종목만 세므로, 수집 순환에서 아직 안 온 종목은 구조적으로 빠진다(하한 성격). "
                      "oracle 은 사후 전체 DB 로 센 값(상한)이다."))


def stage_p03(verbose=True) -> dict:
    out = dict(stage="P0-3", version=VERSION,
               definition=dict(
                   bar_start_at="봉 시작 시각(ts_utc)",
                   bar_close_at="봉 종료 = bar_start_at + 60s",
                   first_received_at="수집기가 봉을 실제로 받은 시각(bar_receipts.received_at)",
                   feature_ready_at="특징량 계산에 쓰는 마지막 봉의 first_received_at(그 시점에 특징 확정)",
                   decision_at="5분 격자 고정 판단 시각(예: 09:05:00 · 격자 경계)",
                   first_executable_at="decision_at 이후 첫 체결 가능 봉의 시가 = 다음 봉 시작(+60s) — 보수적으로 +1봉",
                   event_anchor_at="사건 t0 봉 시작 시각",
                   surge_threshold_crossed_at="기준 종가×1.05 를 처음 넘은 봉의 종가 시각"),
               receipts={}, breadth_split={})
    for mkt in MARKETS:
        out["receipts"][mkt] = receipt_latency(mkt)
    # 시각 8종 실측(사건 표본) — 실제 수신 지연·급등 문턱 돌파 시각까지 분리
    rows_by = {m: load_rows(m) for m in MARKETS}
    ts_example = {}
    for mkt, rows in rows_by.items():
        cfg = MARKETS[mkt]
        role, W = rows["role"], rows["W"]
        em = np.flatnonzero((role == 0) & (W == 60))
        if len(em) == 0:
            ts_example[mkt] = dict(n=0)
            continue
        con = _ro(cfg["db"])
        picks = em[:12]
        rec = []
        delays = []
        for r in picks:
            sid = int(rows["sid"][r]); sym = str(rows["symbols"][sid])
            t0 = int(rows["ts"][r]); c0 = float(rows["price"][r])
            lag = _symbol_receipt_lag(con, cfg, sym)
            lag_med = float(np.median(lag)) if lag is not None and len(lag) else None
            try:
                rows_db = con.execute(
                    f"select {cfg['tsx']}, high from candles_1m where {cfg['col']}=? and {cfg['tsx']} between ? and ? "
                    f"order by 1", (sym, t0, t0 + 60 * 60)).fetchall()
            except Exception:
                rows_db = []
            cross = None
            for t_, h_ in rows_db:
                if h_ is not None and h_ >= c0 * (1 + THR):
                    cross = int(t_) + 60
                    break
            close_at = t0 + 60
            feat_ready = close_at + int(round(lag_med)) if lag_med is not None else None
            grid_dec = int(math.ceil(close_at / 300.0) * 300)
            dec = (int(math.ceil(feat_ready / 300.0) * 300) if feat_ready is not None else grid_dec)
            d = dict(bar_start_at=t0, bar_close_at=close_at,
                     first_received_at=feat_ready, feature_ready_at=feat_ready,
                     grid_decision_at=grid_dec, decision_at=dec,
                     first_executable_at=dec + 60,
                     event_anchor_at=t0,
                     surge_threshold_crossed_at=cross,
                     receipt_lag_sec=(round(lag_med, 1) if lag_med is not None else None))
            rec.append(d)
            delays.append(dec - grid_dec)
        con.close()
        delays = np.array(delays)
        ts_example[mkt] = dict(
            n_events_w60=int(len(em)), sample=int(len(rec)),
            lag_source=("종목별 bar_receipts 실측(중앙값)" if rec and rec[0]["receipt_lag_sec"] is not None
                        else "bar_receipts 없음 — 지연 미실측(추정하지 않음)"),
            examples=rec[:5],
            grid_delay_share_1plus=round(float((delays > 0).mean()), 3) if len(delays) else None,
            grid_delay_median_sec=int(np.median(delays)) if len(delays) else None,
            order_violations=dict(
                naive_grid_decision_before_feature_ready=int((delays > 0).sum()),
                n=int(len(delays))),
            note=("decision_at 은 '봉 종료 → 다음 5분 격자'인데, 수신 지연이 있으면 그 격자에서는 특징이 "
                  "아직 확정되지 않는다. 위 grid_delay 는 실제로 몇 초/몇 격자 밀리는지를 잰 값이다."))

    out["timestamps"] = ts_example

    # breadth5_asof vs oracle — 수신기록이 있는 구간에서 직접 비교
    for mkt, rows in rows_by.items():
        role, W = rows["role"], rows["W"]
        em = (role == 0) & (W == 60)
        ora = rows["X"][:, FIDX["breadth5"]]
        if em.any():
            o_med = round(float(np.nanmedian(ora[em])), 3)
            o_p90 = round(float(np.nanquantile(ora[em], 0.9)), 3)
        else:
            o_med = o_p90 = None
        out["breadth_split"][mkt] = dict(
            events=int(em.sum()), breadth5_oracle_event_median=o_med,
            breadth5_oracle_event_p90=o_p90,
            asof_measure=breadth_asof_vs_oracle(mkt),
            note=("breadth5 는 같은 분 전 종목 +2% 동반 수를 사후 DB 로 센 값이므로 oracle 이다. "
                  "asof 는 bar_receipts 로 '판단시각까지 실제 도착한 봉'만 써서 같은 분을 다시 센 값이다."))
        if verbose:
            am = out["breadth_split"][mkt]["asof_measure"]
            print(f"[p03 {mkt}] oracle_med={o_med} asof_available={am.get('available')} "
                  f"ratio={am.get('asof_over_oracle')}", file=sys.stderr, flush=True)
    (SCR / "p03.json").write_text(json.dumps(out, ensure_ascii=False, indent=1,
                                             default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
                                  encoding="utf-8")
    return out


# ════════════════════════════════════════════════ 공통: AUC·로지스틱
def _auc_mw(xe, xc):
    """Mann–Whitney AUC(동률 평균순위)."""
    e = np.asarray(xe, float); c = np.asarray(xc, float)
    e = e[np.isfinite(e)]; c = c[np.isfinite(c)]
    n1, n2 = len(e), len(c)
    if n1 < 5 or n2 < 5:
        return None
    allv = np.concatenate([e, c])
    order = np.argsort(allv, kind="mergesort")
    sv = allv[order]
    rank = np.empty(len(allv))
    sr = np.arange(1, len(allv) + 1, dtype=float)
    i = 0
    while i < len(sv):
        j = i
        while j + 1 < len(sv) and sv[j + 1] == sv[i]:
            j += 1
        if j > i:
            sr[i:j + 1] = sr[i:j + 1].mean()
        i = j + 1
    rank[order] = sr
    return float((rank[:n1].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n2))


def _auc_label(x, y, min_each=30):
    """이진 라벨에 대한 특징 AUC(양성 점수로)."""
    x = np.asarray(x, float); y = np.asarray(y)
    ok = np.isfinite(x) & (y >= 0)
    a = x[ok & (y == 1)]; b = x[ok & (y == 0)]
    if len(a) < min_each or len(b) < min_each:
        return None
    return _auc_mw(a, b)


def _logit_fit(Xtr, ytr, Xte, yte, iters=400, lr=0.5, l2=1e-3):
    """표준화 + 경사하강 로지스틱. 반환: (계수, 학습 AUC, 시험 AUC)."""
    mu = np.nanmean(Xtr, axis=0); sd = np.nanstd(Xtr, axis=0)
    sd = np.where(sd > 1e-9, sd, 1.0)

    def prep(A):
        B = (A - mu) / sd
        B = np.where(np.isfinite(B), B, 0.0)
        return np.clip(B, -6, 6)
    A = prep(Xtr); B = prep(Xte)
    A = np.c_[np.ones(len(A)), A]; B = np.c_[np.ones(len(B)), B]
    w = np.zeros(A.shape[1])
    y = ytr.astype(float)
    for _ in range(iters):
        z = A @ w
        p = 1.0 / (1.0 + np.exp(-np.clip(z, -30, 30)))
        g = A.T @ (p - y) / len(y) + l2 * np.r_[0.0, w[1:]]
        w -= lr * g
    pa = 1.0 / (1.0 + np.exp(-np.clip(A @ w, -30, 30)))
    pb = 1.0 / (1.0 + np.exp(-np.clip(B @ w, -30, 30)))
    return (w, _auc_mw(pa[ytr == 1], pa[ytr == 0]), _auc_mw(pb[yte == 1], pb[yte == 0]))


def _auc_ci(x, y, min_each=5):
    """라벨 AUC + Hanley–McNeil 95%CI(군집 미보정 — 사건중심 auc_cliffs 와 같은 근사)."""
    x = np.asarray(x, float); y = np.asarray(y)
    ok = np.isfinite(x) & (y >= 0)
    a = x[ok & (y == 1)]; b = x[ok & (y == 0)]
    n1, n2 = len(a), len(b)
    if n1 < min_each or n2 < min_each:
        return None
    auc = _auc_mw(a, b)
    if auc is None:
        return None
    q1 = auc / (2 - auc) if auc < 1 else 0.0
    q2 = 2 * auc * auc / (1 + auc) if auc > 0 else 0.0
    var = (auc * (1 - auc) + (n1 - 1) * (q1 - auc * auc) + (n2 - 1) * (q2 - auc * auc)) / (n1 * n2)
    se = math.sqrt(max(var, 0.0))
    return dict(auc=round(float(auc), 4), n_pos=int(n1), n_neg=int(n2),
                ci95=[round(float(max(0.0, auc - 1.96 * se)), 4),
                      round(float(min(1.0, auc + 1.96 * se)), 4)] if se > 0 else None)


def _strat_auc_label(x, y, strata, nstrata=10, min_n=40):
    """층 안에서 특징-라벨 AUC 가중평균(층 = 유동성 십분위 등)."""
    num = den = 0.0
    used = 0
    for s in range(nstrata):
        m = (strata == s)
        a = _auc_label(x[m], y[m], min_each=min_n)
        if a is None:
            continue
        ne = int((m & (y == 1)).sum()); nc = int((m & (y == 0)).sum())
        w = ne * nc / max(ne + nc, 1)
        num += w * a; den += w; used += 1
    return (round(float(num / den), 4) if den else None), used


# ════════════════════════════════════════════════ P0-4 Fixed-decision 데이터셋
FD_W = (5, 15, 30, 60)
FD_TP, FD_SL = 0.05, 0.03
FD_K = 61


def _evsrc():
    mod = globals().get("_EVSRC")
    if mod is None:
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "evsrc_mod", str(RES / "event_pattern_discovery_20261121.py"))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        globals()["_EVSRC"] = mod
    return mod


def _fd_payoff(o, h, l, c, ts, j, off, K=FD_K):
    """진입 오프셋 off분: 다음 봉 시가 진입, 60분 내 최초 TP(+5%)/SL(−3%), 아니면 60분 뒤 종가."""
    n = len(j)
    ar = np.arange(n)
    jj = j + off
    okk = jj < len(ts)
    jc = np.clip(jj, 0, len(ts) - 1)
    px = np.where(okk, o[jc], np.nan)
    tbase = ts[jc]
    idx = jj[:, None] + np.arange(K)[None, :]
    inb = idx < len(ts)
    ic = np.clip(idx, 0, len(ts) - 1)
    H = np.where(inb, h[ic], -np.inf)
    L = np.where(inb, l[ic], np.inf)
    C = np.where(inb, c[ic], np.nan)
    T = np.where(inb, ts[ic], np.iinfo(np.int64).max)
    m = inb & (T <= (tbase[:, None] + 3600))
    tp = m & (H >= (px * (1 + FD_TP))[:, None])
    sl = m & (L <= (px * (1 - FD_SL))[:, None])
    a, s = tp.any(1), sl.any(1)
    tt = T[ar, tp.argmax(1)]
    ss = T[ar, sl.argmax(1)]
    lastk = np.maximum(m.sum(1) - 1, 0)
    cl = C[ar, lastk]
    with np.errstate(invalid="ignore", divide="ignore"):
        ret = cl / px - 1.0
    ret = np.where(a & (~s | (tt <= ss)), FD_TP, ret)
    ret = np.where(s & (~a | (ss < tt)), -FD_SL, ret)
    return np.where(okk & np.isfinite(px), ret, np.nan)


def _kr_tick(price):
    """KRX 호가단위(2023 개편 이후 구간)."""
    p = np.asarray(price, float)
    return np.where(p < 2000, 1.0, np.where(p < 5000, 5.0, np.where(p < 20000, 10.0,
                    np.where(p < 50000, 50.0, np.where(p < 200000, 100.0,
                             np.where(p < 500000, 500.0, 1000.0))))))


def fixed_decision_market(mkt: str, grid_sec: int = 300, sample_frac: float = 0.0,
                          verbose=True) -> dict:
    """5분 고정 판단시점 데이터셋. 판단시점 t=봉 종료(5분 격자), 진입=다음 봉 시가.

    행: 적격 종목(봉≥300·연속률≥0.10·가격바닥 이상)의 '유효·격자 정렬' 봉.
    라벨: 진입가 대비 5/15/30/60분 내 고가 +5% 여부(비급등 포함), 60분 내 최초 TP/SL 도달 분.
    저장: 전체 행 원장(집계·경제성용) + 종목 확률표본의 특징 26개(ML 연결용).
    """
    evsrc = _evsrc()
    sc = load_scan(mkt)
    stats = json.loads(str(sc["stats"]))
    cfg = MARKETS[mkt]
    mtab = dict(minute=sc["minute"], med_ret60=sc["med_ret60"], breadth5=sc["breadth5"])
    rng = np.random.default_rng(20261121)
    eligible = [s for s in stats if s.get("bars", 0) >= 300 and (s.get("dens") or 0) >= 0.10
                and (s.get("tv60_med") or 0) > 0]
    take = {s["sid"] for s in eligible if rng.random() < sample_frac}
    LED = ("sid", "dec", "day", "price", "entry", "logtv", "breadth5", "lead", "n2", "upf",
           "nb10", "ret5", "ret60", "span60", "atr60", "lab5", "lab15", "lab30", "lab60",
           "t_tp", "t_sl", "first", "ambig", "r0", "r1", "r5", "anytrig")
    led = {k: [] for k in LED}
    FEA = ("X", "dec", "sid", "day", "price", "entry", "logtv", "nb10", "anytrig",
           "lab5", "lab15", "lab30", "lab60", "t_tp", "t_sl", "first", "r0", "r1", "r5")
    fea = {k: [] for k in FEA}
    day_ids = {}
    rows_by_day = {}
    pos_by_day = {W: {} for W in FD_W}
    pos = {W: 0 for W in FD_W}
    per_sym_pos = {W: [] for W in FD_W}
    per_sym_rows = []
    cnt = dict(symbols=0, rows=0)
    con = _ro(cfg["db"])
    t0 = time.time()
    for s in eligible:
        sid, sym = s["sid"], s["symbol"]
        b = evsrc.load_bars(con, mkt, sym)
        if b is None or len(b["ts"]) < 300:
            continue
        ts, o, h, l, c = b["ts"], b["o"], b["h"], b["l"], b["c"]
        tod, dayl = evsrc.day_tod(mkt, ts)
        dayl = np.array([str(x) for x in dayl], dtype=object)
        cal = evsrc._LOCAL.get(mkt) or evsrc.SessionCalendar(mkt)
        evsrc._LOCAL[mkt] = cal
        sess = cal.session_of(ts)
        st, bs = evsrc.blocks(ts, sess, dayl)
        X, D = evsrc.feature_matrix(mkt, b, bs, mtab)
        valid = (np.isfinite(X[:, FIDX["log_tv60"]]) & np.isfinite(c) & (c >= cfg["floor"])
                 & (np.nan_to_num(D[:, DIAG.index("bars60")], nan=0.0) >= 10))
        gi = np.flatnonzero(valid & (((ts + 60) % grid_sec) == 0))
        gi = gi[(gi + 1) < len(ts)]
        if not len(gi):
            continue
        j = gi + 1
        entry = o[j]
        ok = np.isfinite(entry) & (entry > 0)
        gi, j, entry = gi[ok], j[ok], entry[ok]
        if not len(gi):
            continue
        n = len(gi)
        dec = ts[gi] + 60
        ar = np.arange(n)
        idx = j[:, None] + np.arange(FD_K)[None, :]
        inb = idx < len(ts)
        ic = np.clip(idx, 0, len(ts) - 1)
        HH = np.where(inb, h[ic], -np.inf)
        LL = np.where(inb, l[ic], np.inf)
        CC = np.where(inb, c[ic], np.nan)
        TT = np.where(inb, ts[ic], np.iinfo(np.int64).max)
        lab = {}
        has = {}
        for Wk in FD_W:
            m = inb & (TT <= (dec[:, None] + Wk * 60))
            has[Wk] = m.any(1)
            lab[Wk] = np.where(m, HH, -np.inf).max(1) >= entry * (1 + FD_TP)
        m60 = inb & (TT <= (dec[:, None] + 3600))
        tpm = m60 & (HH >= (entry * (1 + FD_TP))[:, None])
        slm = m60 & (LL <= (entry * (1 - FD_SL))[:, None])
        atp, asl = tpm.any(1), slm.any(1)
        ttp = np.where(atp, (TT[ar, tpm.argmax(1)] - dec) / 60.0, -1.0)
        tsl = np.where(asl, (TT[ar, slm.argmax(1)] - dec) / 60.0, -1.0)
        first = np.where(atp & (~asl | (ttp <= tsl)), 1,
                         np.where(asl & (~atp | (tsl < ttp)), -1, 0))
        ambig = atp & asl & (ttp == tsl)
        r0 = _fd_payoff(o, h, l, c, ts, j, 0)
        r1 = _fd_payoff(o, h, l, c, ts, j, 1)
        r5 = _fd_payoff(o, h, l, c, ts, j, 5)
        det = evsrc.detector_flags(X, D)
        anyt = np.zeros(len(ts), bool)
        tr_new = np.arange(len(ts)) + 1
        for di, dn in enumerate(evsrc.DETECTORS):
            if dn not in TRIGGERS:
                continue
            cs = np.concatenate([[0], np.cumsum(det[dn].astype(np.int64))])
            lo15 = np.searchsorted(ts, ts - 900, "left")
            anyt |= (cs[tr_new] - cs[np.clip(lo15, 0, None)]) > 0
        s10 = np.searchsorted(ts, ts[gi] - 600, "left")
        nb10 = (gi + 1 - np.clip(s10, 0, None)).astype(np.int16)
        dlab = dayl[gi]
        dids = np.array([day_ids.setdefault(str(x), len(day_ids)) for x in dlab], np.int32)
        cnt["symbols"] += 1
        cnt["rows"] += n
        per_sym_rows.append(n)
        for d_ in np.unique(dids):
            m = dids == d_
            rows_by_day[int(d_)] = rows_by_day.get(int(d_), 0) + int(m.sum())
            for Wk in FD_W:
                pos_by_day[Wk][int(d_)] = pos_by_day[Wk].get(int(d_), 0) + int(lab[Wk][m].sum())
        for Wk in FD_W:
            pos[Wk] += int(lab[Wk].sum())
            per_sym_pos[Wk].append(int(lab[Wk].sum()))
        led["sid"].append(np.full(n, sid, np.int32))
        led["dec"].append(dec.astype(np.int64))
        led["day"].append(dids)
        led["price"].append(c[gi].astype(np.float32))
        led["entry"].append(entry.astype(np.float32))
        led["logtv"].append(X[gi, FIDX["log_tv60"]])
        led["breadth5"].append(X[gi, FIDX["breadth5"]])
        led["lead"].append(X[gi, FIDX["lead_min"]])
        led["n2"].append(X[gi, FIDX["n2_price_per_tv"]])
        led["upf"].append(X[gi, FIDX["up_frac10"]])
        led["nb10"].append(nb10)
        led["ret5"].append(X[gi, FIDX["ret5"]])
        led["ret60"].append(X[gi, FIDX["ret60"]])
        led["span60"].append(D[gi, DIAG.index("span60_min")])
        led["atr60"].append(D[gi, DIAG.index("atr60_pct")])
        for Wk in FD_W:
            led[f"lab{Wk}"].append(np.where(has[Wk], lab[Wk], -1).astype(np.int8))
        led["t_tp"].append(ttp.astype(np.float32))
        led["t_sl"].append(tsl.astype(np.float32))
        led["first"].append(first.astype(np.int8))
        led["ambig"].append(ambig.astype(np.uint8))
        led["r0"].append(r0.astype(np.float32))
        led["r1"].append(r1.astype(np.float32))
        led["r5"].append(r5.astype(np.float32))
        led["anytrig"].append(anyt[gi].astype(np.uint8))
        if sid in take:
            fea["X"].append(X[gi].astype(np.float32))
            fea["dec"].append(dec.astype(np.int64))
            fea["sid"].append(np.full(n, sid, np.int32))
            fea["day"].append(dids)
            fea["price"].append(c[gi].astype(np.float32))
            fea["entry"].append(entry.astype(np.float32))
            fea["logtv"].append(X[gi, FIDX["log_tv60"]])
            fea["nb10"].append(nb10)
            fea["anytrig"].append(anyt[gi].astype(np.uint8))
            for Wk in FD_W:
                fea[f"lab{Wk}"].append(np.where(has[Wk], lab[Wk], -1).astype(np.int8))
            fea["t_tp"].append(ttp.astype(np.float32))
            fea["t_sl"].append(tsl.astype(np.float32))
            fea["first"].append(first.astype(np.int8))
            fea["r0"].append(r0.astype(np.float32))
            fea["r1"].append(r1.astype(np.float32))
            fea["r5"].append(r5.astype(np.float32))
        if verbose and cnt["symbols"] % 300 == 0:
            print(f"  [p04 {mkt}] {cnt['symbols']} symbols rows={cnt['rows']} "
                  f"{time.time() - t0:.0f}s", file=sys.stderr, flush=True)
    con.close()
    names = [d for d, _ in sorted(day_ids.items(), key=lambda kv: kv[1])]
    out = dict(market=mkt, grid_sec=grid_sec,
               design=("5분 고정 판단시점 · 당시 종료된 봉만 사용(미래 정보 없음) · 진입=다음 봉 시가 · "
                       "급등/비급등 모두 포함"),
               label_def=dict(tp_pct=FD_TP * 100, sl_pct=FD_SL * 100, horizon_min=60,
                              surge="진입가 대비 W분 내 고가 +5%",
                              entry="판단시점 다음 봉 시가(first_executable_at)",
                              first="60분 내 최초 도달: +1 TP, -1 SL, 0 미도달"),
               eligible_symbols=len(eligible), used_symbols=cnt["symbols"], rows=cnt["rows"],
               rows_per_symbol=dict(mean=round(cnt["rows"] / max(cnt["symbols"], 1), 1),
                                    median=float(np.median(per_sym_rows)) if per_sym_rows else None,
                                    p90=round(float(np.quantile(per_sym_rows, 0.9)), 1) if per_sym_rows else None),
               positives={str(W): pos[W] for W in FD_W},
               negatives={str(W): cnt["rows"] - pos[W] for W in FD_W},
               base_rate={str(W): round(pos[W] / max(cnt["rows"], 1), 5) for W in FD_W},
               symbols_with_positive={str(W): int(sum(1 for v in per_sym_pos[W] if v > 0)) for W in FD_W},
               positives_per_symbol={str(W): dict(
                   median=(float(np.median([v for v in per_sym_pos[W] if v > 0]))
                           if any(v > 0 for v in per_sym_pos[W]) else None),
                   p90=(round(float(np.quantile([v for v in per_sym_pos[W] if v > 0], 0.9)), 1)
                        if any(v > 0 for v in per_sym_pos[W]) else None)) for W in FD_W},
               days=names,
               rows_by_day={names[k]: v for k, v in sorted(rows_by_day.items())},
               base_rate_by_day={str(W): {names[k]: round(v / max(rows_by_day.get(k, 1), 1), 5)
                                          for k, v in sorted(pos_by_day[W].items())} for W in FD_W},
               sample=dict(prob=sample_frac, symbols=len(take),
                           rows=int(sum(len(a) for a in fea["dec"]))),
               elapsed_sec=round(time.time() - t0, 1))
    cat = {k: (np.concatenate(v) if v else np.array([])) for k, v in led.items()}
    np.savez_compressed(SCR / f"fd_ledger_{mkt}.npz", **cat,
                        feat_names=np.array(FEATS, dtype=object),
                        symbols=np.array([s["symbol"] for s in stats], dtype=object),
                        days=np.array(names, dtype=object))
    if fea["dec"]:
        fcat = {k: (np.concatenate(v) if v else np.array([])) for k, v in fea.items()}
        np.savez_compressed(SCR / f"fd_feat_{mkt}.npz", **fcat,
                            feat_names=np.array(FEATS, dtype=object),
                            symbols=np.array([s["symbol"] for s in stats], dtype=object),
                            days=np.array(names, dtype=object))
        out["feature_sample_path"] = f"research/{SCR.name}/fd_feat_{mkt}.npz"
        out["feature_sample_rows"] = int(len(fcat["dec"]))
        # CSV 샘플(스키마 확인용, 앞 2,000행)
        n_csv = min(2000, len(fcat["dec"]))
        cols = (["sid", "dec", "day", "price", "entry", "logtv", "nb10", "anytrig",
                 "lab5", "lab15", "lab30", "lab60", "t_tp", "t_sl", "first",
                 "r0", "r1", "r5"] + list(FEATS))
        with (SCR / f"fd_sample_{mkt}.csv").open("w", encoding="utf-8") as f:
            f.write(",".join(cols) + "\n")
            for r in range(n_csv):
                v = ([int(fcat["sid"][r]), int(fcat["dec"][r]), names[int(fcat["day"][r])],
                      f"{float(fcat['price'][r]):.6g}", f"{float(fcat['entry'][r]):.6g}",
                      f"{float(fcat['logtv'][r]):.4f}", int(fcat["nb10"][r]), int(fcat["anytrig"][r]),
                      int(fcat["lab5"][r]), int(fcat["lab15"][r]), int(fcat["lab30"][r]),
                      int(fcat["lab60"][r]), f"{float(fcat['t_tp'][r]):.1f}",
                      f"{float(fcat['t_sl'][r]):.1f}", int(fcat["first"][r]),
                      f"{float(fcat['r0'][r]):.5f}", f"{float(fcat['r1'][r]):.5f}",
                      f"{float(fcat['r5'][r]):.5f}"]
                     + [f"{float(fcat['X'][r, k]):.6g}" for k in range(len(FEATS))])
                f.write(",".join(str(x) for x in v) + "\n")
        out["csv_path"] = f"research/{SCR.name}/fd_sample_{mkt}.csv"
    out["ledger_path"] = f"research/{SCR.name}/fd_ledger_{mkt}.npz"
    (SCR / f"p04_{mkt}.json").write_text(json.dumps(out, ensure_ascii=False, indent=1,
                                                    default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
                                         encoding="utf-8")
    if verbose:
        print(f"[p04 {mkt}] rows={out['rows']} base={out['base_rate']} sample={out['sample']}",
              file=sys.stderr, flush=True)
    return out


def _fd_market_sample(mkt):
    d = np.load(SCR / f"fd_feat_{mkt}.npz", allow_pickle=True)
    return {k: d[k] for k in d.files}


def _event_strata(mkt):
    """P0-1 과 같은 ret5×log_tv60 9층 경계(DEV 사건+대조군)."""
    rows = load_rows(mkt)
    X, role, W, sid, dayk = rows["X"], rows["role"], rows["W"], rows["sid"], rows["dayk"]
    days = rows["days"]
    split, _, _ = split_of(dayk, days)
    keep, _ = cap_keep(role, sid, dayk, rows["ev"])
    em = (role == 0) & (W == 60) & keep & (split == 0)
    cm = (role == 2) & (W == 60) & keep & (split == 0)
    return strata_quantiles(X, np.flatnonzero(em), np.flatnonzero(cm))


def feature_survival_fd(mkt, fd: dict) -> dict:
    """Fixed-decision 표본에서 '실제 판단시점' 특징 생존(AUC, 비급등 포함) — 사건중심 층화 AUC 와 대조."""
    evsrc = _evsrc()
    fs = _fd_market_sample(mkt)
    days = [str(x) for x in fs["days"]]
    split, dev_days, oos_days = split_of(fs["day"], days)
    ltv = fs["logtv"].astype(np.float64)
    ql = np.nanquantile(ltv[split == 0], [0.2, 0.4, 0.6, 0.8])
    liq_q = np.digitize(ltv, ql)
    try:
        tod, _ = evsrc.day_tod(mkt, fs["dec"])
        tod = np.asarray(tod)
        tq = np.nanquantile(tod[split == 0], [1 / 3, 2 / 3])
        tband = np.digitize(tod, tq)
    except Exception:
        tband = np.zeros(len(ltv), np.int64)
    an = json.loads((SRC / f"{mkt}_analyze.json").read_text(encoding="utf-8"))
    ev_ref = {}
    for Wk in ("5", "60"):
        b = an["windows"].get(Wk, {}).get("controls", {}).get("B_same_minute_similar_liquidity", {})
        ev_ref[Wk] = {f["feature"]: (f.get("stratified") or {}).get("auc")
                      for f in b.get("features", [])}
    out = {}
    for Wk in FD_W:
        y = fs[f"lab{Wk}"].astype(np.int64)
        npos = int((y == 1).sum())
        if Wk == 5:
            strata = liq_q.astype(np.int64)
            nstrat = 5
        else:
            strata = (liq_q * 3 + tband).astype(np.int64)
            nstrat = 15
        rows = []
        for fi, fn in enumerate(FEATS):
            x = fs["X"][:, fi].astype(np.float64)
            dev, oos = split == 0, split == 1
            d_ci = _auc_ci(x[dev], y[dev])
            o_ci = _auc_ci(x[oos], y[oos])
            if d_ci is None:
                continue
            s_dev, n1 = _strat_auc_label(x[dev], y[dev], strata[dev], nstrata=nstrat, min_n=12)
            s_oos, n2 = _strat_auc_label(x[oos], y[oos], strata[oos], nstrata=nstrat, min_n=12)
            # 층이 2개 이하로만 성립하면 '층화 AUC'라고 부를 수 없다(양성이 적을 때 실제로 일어난다)
            if n1 < 3:
                s_dev = None
            if n2 < 3:
                s_oos = None
            rows.append(dict(feature=fn, auc_dev=d_ci["auc"], ci_dev=d_ci["ci95"],
                             auc_oos=(o_ci["auc"] if o_ci else None),
                             ci_oos=(o_ci["ci95"] if o_ci else None),
                             strat_auc_dev=s_dev, strat_auc_oos=s_oos,
                             strata_used_dev=n1, strata_used_oos=n2,
                             event_centered_strat_auc_W5=ev_ref["5"].get(fn),
                             event_centered_strat_auc_W60=ev_ref["60"].get(fn),
                             n_dev=d_ci["n_pos"] + d_ci["n_neg"], n_oos=(o_ci["n_pos"] + o_ci["n_neg"]) if o_ci else 0,
                             pos_dev=d_ci["n_pos"], pos_oos=(o_ci["n_pos"] if o_ci else 0)))
        rows.sort(key=lambda r: -abs((r["strat_auc_oos"] if r["strat_auc_oos"] is not None
                                      else (r["auc_oos"] if r["auc_oos"] is not None else 0.5)) - 0.5))
        sig = []
        strict = []
        for r in rows:
            if r["ci_oos"] is None or r["auc_oos"] is None:
                continue
            same_dir = ((r["auc_oos"] - 0.5) * (r["auc_dev"] - 0.5)) > 0
            excl = (r["ci_oos"][0] > 0.5) or (r["ci_oos"][1] < 0.5)
            if same_dir and excl:
                sig.append(dict(feature=r["feature"], auc_oos=r["auc_oos"],
                                direction=("+" if r["auc_oos"] > 0.5 else "-")))
            sd = r["strat_auc_dev"]; so = r["strat_auc_oos"]
            if sd is not None and so is not None and ((so - 0.5) * (sd - 0.5) > 0) and abs(so - 0.5) >= 0.10:
                strict.append(dict(feature=r["feature"], strat_auc_dev=sd, strat_auc_oos=so,
                                   direction=("+" if so > 0.5 else "-")))
        nop = []
        if Wk >= 15:
            key = fs["sid"].astype(np.int64) * 10_000_000 + (fs["dec"].astype(np.int64) // 3600)
            _, fi_ = np.unique(key, return_index=True)
            sub = np.zeros(len(fs["dec"]), bool)
            sub[fi_] = True
            oos_sub = sub & (split == 1)
            for r in [t for t in rows if t["auc_oos"] is not None][:3]:
                xx = fs["X"][:, FIDX[r["feature"]]].astype(np.float64)
                dd = _auc_ci(xx[oos_sub], y[oos_sub])
                nop.append(dict(feature=r["feature"], n_rows=int(oos_sub.sum()),
                                auc_non_overlap=(dd["auc"] if dd else None),
                                ci95=(dd["ci95"] if dd else None),
                                auc_full_overlap=r["auc_oos"]))
        out[str(Wk)] = dict(stratification=("유동성 5분위" if Wk == 5 else "유동성 5분위 × 세션시간 3분위(15층)"),
                            non_overlap_check=nop,
                            n_pos_oos=int((y[(split == 1)] == 1).sum()),
                            n_pos_dev=int((y[(split == 0)] == 1).sum()),
                            rows=rows,
                            oos_significant=sig,
                            survived_strict=strict,
                            survival_rule=("생존(엄격) = DEV·OOS 층화 AUC 방향 일치 & |OOS−0.5| ≥ 0.10. "
                                           "oos_significant = OOS AUC 95%CI가 0.5를 배제(방향은 DEV와 일치)."))
    out["note"] = ("층화 AUC 가 — 인 경우는 OOS 양성이 적어 층(유동성 5분위 등)이 3개 미만으로만 성립한 것이다"
                   "(층화 AUC 라 부르지 않는다). 사건중심 AUC 는 '급등 사건 vs 1:1 대조군'이고, 여기 AUC 는 '전 시장 5분 판단시점에서 그 특징이 "
                   "이후 +5% 급등을 얼마나 가려내는가'(비급등 포함, 기저율 0.2~2.5%)다. 숫자를 그대로 비교하지 않는다. "
                   "CI 는 Hanley–McNeil 근사(군집 미보정)이므로 군집효과만큼 실제보다 좁다.")
    out["dev_days"] = dev_days
    out["oos_days"] = oos_days
    out["n_sample_rows"] = int(len(fs["dec"]))
    out["base_rate"] = {str(W): (round(float((fs[f"lab{W}"][fs[f"lab{W}"] >= 0] == 1).mean()), 5))
                        for W in FD_W}
    return out


def stage_p04(verbose=True) -> dict:
    out = dict(stage="P0-4", version=VERSION,
               design="5분 고정 판단시점 데이터셋 + 사건중심 대비 특징 생존 비교", markets={},
               survival={})
    frac = dict(UP=0.40, KR=0.13, US=0.13)
    for mkt in MARKETS_TODO:
        if (SCR / f"p04_{mkt}.json").exists() and (SCR / f"fd_ledger_{mkt}.npz").exists():
            out["markets"][mkt] = json.loads((SCR / f"p04_{mkt}.json").read_text(encoding="utf-8"))
            if verbose:
                print(f"[p04 {mkt}] 기존 산출물 재사용(재계산 생략)", file=sys.stderr, flush=True)
        else:
            out["markets"][mkt] = fixed_decision_market(mkt, sample_frac=frac.get(mkt, 0.15),
                                                        verbose=verbose)
        out["survival"][mkt] = feature_survival_fd(mkt, out["markets"][mkt])
    p = SCR / "p04.json"
    prev = json.loads(p.read_text(encoding="utf-8")) if p.exists() else dict(markets={}, survival={})
    prev.setdefault("markets", {}).update(out["markets"])
    prev.setdefault("survival", {}).update(out["survival"])
    prev.update({k: v for k, v in out.items() if k not in ("markets", "survival")})
    p.write_text(json.dumps(prev, ensure_ascii=False, indent=1,
                            default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
                 encoding="utf-8")
    return out


# ════════════════════════════════════════════════ P1-1 OOS 독립성·층화 AUC CI·다중검정
def _boot_strat_ci(xe, xc, se, sc, cl_e, cl_c, B=120, nstrata=9, min_n=8, seed=20261121):
    """층화(9층) AUC 자체의 부트스트랩 95% CI — 군집(종목·날짜) 재표본."""
    rng = np.random.default_rng(seed)

    def stat(ie, ic):
        num = den = 0.0
        for s in range(nstrata):
            me = se[ie] == s
            mc = sc[ic] == s
            if me.sum() < min_n or mc.sum() < min_n:
                continue
            a = _auc_mw(xe[ie][me], xc[ic][mc])
            if a is None:
                continue
            w = me.sum() * mc.sum() / (me.sum() + mc.sum())
            num += w * a
            den += w
        return (num / den if den else None)
    point = stat(np.arange(len(xe)), np.arange(len(xc)))
    if B <= 0:
        return dict(point=(round(float(point), 4) if point is not None else None), ci95=None, B=0)
    ue, inv_e = np.unique(cl_e, return_inverse=True)
    uc, inv_c = np.unique(cl_c, return_inverse=True)
    ge = [np.flatnonzero(inv_e == k) for k in range(len(ue))]
    gc = [np.flatnonzero(inv_c == k) for k in range(len(uc))]
    draws = []
    for _ in range(B):
        ie = np.concatenate([ge[k] for k in rng.integers(0, len(ue), len(ue))])
        ic = np.concatenate([gc[k] for k in rng.integers(0, len(uc), len(uc))])
        v = stat(ie, ic)
        if v is not None:
            draws.append(v)
    draws = np.array(draws)
    return dict(point=(round(float(point), 4) if point is not None else None),
                ci95=[round(float(np.quantile(draws, 0.025)), 4),
                      round(float(np.quantile(draws, 0.975)), 4)] if len(draws) > 20 else None,
                B=int(len(draws)),
                share_above_0_5=round(float((draws > 0.5).mean()), 3) if len(draws) else None)


def p1_independence(verbose=True) -> dict:
    """P1-1: 층화 AUC 자체 95%CI(군집 부트스트랩) + 시험 수·다중검정 + OOS 재사용 이력."""
    out = dict(stage="P1-1", method="층화(9층) AUC 자체 군집(종목·날짜) 부트스트랩 B=120 · "
                                "시험 수·Bonferroni 기준 병기", markets={}, totals={})
    n_hypo = 0
    n_feat_tests = 0
    for mkt in MARKETS:
        rows = load_rows(mkt)
        X, role, ev, W, sid, dayk = rows["X"], rows["role"], rows["ev"], rows["W"], rows["sid"], rows["dayk"]
        days = rows["days"]
        split, dev_days, oos_days = split_of(dayk, days)
        keep, _ = cap_keep(role, sid, dayk, ev)
        an = json.loads((SRC / f"{mkt}_analyze.json").read_text(encoding="utf-8"))
        mk = dict(dev_days=dev_days, oos_days=oos_days, windows={}, tested={})
        for Wk in (5, 30, 60):
            hp = json.loads((SRC / f"{mkt}_hypo_W{Wk}.json").read_text(encoding="utf-8"))
            mk["tested"][str(Wk)] = dict(candidates_tested=int(hp.get("candidates_tested", 0)),
                                         feature_pool=len(hp.get("feature_pool", [])),
                                         bonferroni_alpha=hp.get("bonferroni_alpha"),
                                         hits=len(hp.get("hits", [])))
            n_hypo += int(hp.get("candidates_tested", 0))
            b = an["windows"][str(Wk)]["controls"].get("B_same_minute_similar_liquidity", {})
            feats = [f for f in b.get("features", []) if f.get("stratified")]
            feats.sort(key=lambda r: -abs(r["stratified"]["auc"] - 0.5))
            pick = feats[:3]
            em = (role == 0) & (W == Wk) & keep & (split == 1)
            cm = (role == 2) & (W == Wk) & keep & (split == 1)
            re_r = np.flatnonzero(em)
            rc_r = np.flatnonzero(cm)
            em_d = np.flatnonzero((role == 0) & (W == Wk) & keep & (split == 0))
            cm_d = np.flatnonzero((role == 2) & (W == Wk) & keep & (split == 0))
            qr = np.nanquantile(np.concatenate([X[em_d, FIDX["ret5"]], X[cm_d, FIDX["ret5"]]]), [1 / 3, 2 / 3])
            ql = np.nanquantile(np.concatenate([X[em_d, FIDX["log_tv60"]], X[cm_d, FIDX["log_tv60"]]]), [1 / 3, 2 / 3])
            se = np.digitize(X[re_r, FIDX["ret5"]], qr) * 3 + np.digitize(X[re_r, FIDX["log_tv60"]], ql)
            sc = np.digitize(X[rc_r, FIDX["ret5"]], qr) * 3 + np.digitize(X[rc_r, FIDX["log_tv60"]], ql)
            cl_e = np.array([f"{sid[r]}|{dayk[r]}" for r in re_r])
            cl_c = np.array([f"{sid[r]}|{dayk[r]}" for r in rc_r])
            em_all = np.flatnonzero((role == 0) & (W == Wk) & keep)
            cm_all = np.flatnonzero((role == 2) & (W == Wk) & keep)
            se_all = np.digitize(X[em_all, FIDX["ret5"]], qr) * 3 + np.digitize(X[em_all, FIDX["log_tv60"]], ql)
            sc_all = np.digitize(X[cm_all, FIDX["ret5"]], qr) * 3 + np.digitize(X[cm_all, FIDX["log_tv60"]], ql)
            win = []
            for f in pick:
                fi = FIDX[f["feature"]]
                xe = X[re_r, fi].astype(np.float64)
                xc = X[rc_r, fi].astype(np.float64)
                st = _boot_strat_ci(xe, xc, se, sc, cl_e, cl_c)
                xa = X[em_all, fi].astype(np.float64)
                xb = X[cm_all, fi].astype(np.float64)
                full = _boot_strat_ci(xa, xb, se_all, sc_all,
                                      np.array([f"{sid[r]}|{dayk[r]}" for r in em_all]),
                                      np.array([f"{sid[r]}|{dayk[r]}" for r in cm_all]), B=0)
                win.append(dict(feature=f["feature"], strat_auc_reported=f["stratified"]["auc"],
                                point_all_rows=full.get("point"),
                                bootstrap=st, iid_auc_ci=f.get("ci95"),
                                note=("point_all_rows = 전체 창(DEV+OOS, 캡) 기준 층화 AUC — 1차 보고와 같은 모집단. "
                                      "bootstrap.point/CI = OOS 만 기준(DEV 분위수로 층 고정). 두 값이 다른 것은 정상이다.")))
            mk["windows"][str(Wk)] = win
        out["markets"][mkt] = mk
    out["totals"] = dict(
        hypothesis_tests=n_hypo,
        feature_screen_tests=26 * 3 * 5 * len(MARKETS),
        window_combos=len(MARKETS) * len((5, 30, 60)),
        feature_screen_note=("특징 스크리닝은 26특징×대조군 3종×창 5종 = 시장당 390회, 합계 1,170회. "
                             "그중 가설로 승격된 것은 9개다(가설 탐색 자체는 시장·창별 후보 188~488회)."),
        oos_reuse=("이 OOS 구간은 2026-11-21 09:18 1차 보고에서 이미 1회 조회됐고, 이번 2차에서 두 번째 조회다. "
                   "같은 OOS 재사용은 '발견'이 아니라 '재현 시도'로만 읽어야 한다."),
        alpha_note="Bonferroni α = 0.05/시장·창 후보 수(예: KR W60 188 → 2.66e-4).")
    return out


# ════════════════════════════════════════════════ P1-2 특징 민감도·증분
def p1_features(verbose=True) -> dict:
    """P1-2: up_frac10 실제 봉수·경계·종목분포, n2_price_per_tv 민감도(가격대·호가·유동성·공백), 결합 증분."""
    out = dict(stage="P1-2", markets={})
    combo = ["n2_price_per_tv", "tv_persist15", "up_frac10", "atr_ratio5_60", "log_tv60"]
    for mkt in MARKETS:
        led = {k: v for k, v in np.load(SCR / f"fd_ledger_{mkt}.npz", allow_pickle=True).items()}
        n_all = len(led["dec"])
        keep_i = np.zeros(n_all, bool)
        keep_i[::2] = True          # AUC 계산 비용 절반(분포·기저율은 전체 사용)
        nb = led["nb10"].astype(np.float64)
        upf = led["upf"].astype(np.float64)
        n2 = led["n2"].astype(np.float64)
        lab5 = led["lab5"].astype(np.int64)
        n2s, lab5s = n2[keep_i], lab5[keep_i]
        ltv = led["logtv"].astype(np.float64)
        px = led["price"].astype(np.float64)
        span = led["span60"].astype(np.float64)
        sid = led["sid"]
        mk = {}
        mk["up_frac10"] = dict(
            rows=int(len(nb)),
            bars_in_10min=dict(mean=round(float(np.nanmean(nb)), 2),
                               median=float(np.nanmedian(nb)),
                               p10=round(float(np.nanquantile(nb, 0.1)), 1),
                               p90=round(float(np.nanquantile(nb, 0.9)), 1),
                               share_lt_5=round(float((nb < 5).mean()), 4),
                               share_lt_8=round(float((nb < 8).mean()), 4)),
            finite_share=round(float(np.isfinite(upf).mean()), 4),
            eq_one_share=round(float(np.nanmean(upf >= 0.999)), 4),
            zero_share=round(float(np.nanmean(upf <= 1e-9)), 4),
            distinct_symbols=int(len(np.unique(sid[np.isfinite(upf)]))),
            window_def="s[10]=첫 봉(ts ≥ t−600s) ~ 현재 봉 포함. 시간창이지 봉 수 고정이 아니다.",
            boundary_note=("거래 공백이 있으면 분모(봉 수)가 줄어 0/1/0.5 같은 경계값이 자주 나온다. "
                           "문턱 0.333·0.4545 는 봉 9개 기준 3~4개 양봉과 같은 값이라, 봉이 3개뿐인 행에서는 "
                           "1개 양봉으로도 넘는다(경계 민감)."))
        # n2 민감도: 가격대·호가단위·유동성·공백
        def band_auc(x, y, b, name, edges=None):
            rows = []
            if edges is not None:
                idx = np.digitize(b, edges)
                for k in range(len(edges) + 1):
                    m = idx == k
                    a = _auc_label(x[m], y[m], min_each=15)
                    rows.append(dict(band=f"{k}", n=int(m.sum()),
                                     lo=round(float(np.nanmin(b[m])), 3) if m.any() else None,
                                     hi=round(float(np.nanmax(b[m])), 3) if m.any() else None,
                                     auc_n2=(round(a, 4) if a else None)))
            return dict(kind=name, bands=rows)
        ed_px = np.nanquantile(px, [0.2, 0.4, 0.6, 0.8])
        ed_ltv = np.nanquantile(ltv, np.linspace(0, 1, 11)[1:-1])
        mk["n2_price_per_tv"] = dict(
            formula="|ret5|×100 / max(tv_ratio5, 0.1) — 호가 깊이가 아니라 '가격반응/거래대금' 비율",
            auc_lab5=(round(float(_auc_label(n2, lab5)), 4) if _auc_label(n2, lab5) else None),
            corr_ret5=round(float(np.corrcoef(np.nan_to_num(n2, nan=0.0),
                                              np.nan_to_num(led["ret5"].astype(np.float64), nan=0.0))[0, 1]), 4),
            by_price_band=band_auc(n2, lab5, px, "price_quintile", ed_px)["bands"],
            by_liquidity_decile=band_auc(n2, lab5, ltv, "log_tv60_decile", ed_ltv)["bands"],
            by_gap=dict(bars10_ge10=_auc_label(n2[nb >= 10], lab5[nb >= 10]),
                        bars10_8_9=_auc_label(n2[(nb >= 8) & (nb < 10)], lab5[(nb >= 8) & (nb < 10)]),
                        bars10_le7=_auc_label(n2[nb <= 7], lab5[nb <= 7]),
                        share_bars10_le7=round(float((nb <= 7).mean()), 4)),
            corr_note="n2 는 |ret5| 를 분자에 포함한다 — 가격이 이미 튄 행에서 커지는 기계적 성분이 있다.")
        if mkt == "KR":
            tk = _kr_tick(px)
            tks = tk; n2t = n2; lab5t = lab5
            mk["n2_price_per_tv"]["by_tick"] = [
                dict(tick=t, n=int((tks == t).sum()),
                     auc_n2=(round(float(_auc_label(n2t[tks == t], lab5t[tks == t])), 4)
                             if (tks == t).sum() > 500 and _auc_label(n2t[tks == t], lab5t[tks == t]) else None))
                for t in sorted(set(tks.tolist()))]
        # 결합 증분(표본특징, lab5)
        fs = _fd_market_sample(mkt)
        days = [str(x) for x in fs["days"]]
        split, dev_days, oos_days = split_of(fs["day"], days)
        y = fs["lab5"].astype(np.int64)
        cols = {f: fs["X"][:, FIDX[f]].astype(np.float64) for f in FEATS}
        single = {f: _auc_label(cols[f][split == 1], y[split == 1]) for f in combo}
        rank = sorted([f for f in combo if single[f]], key=lambda f: -abs(single[f] - 0.5))
        best = rank[0]
        partner = rank[1] if len(rank) > 1 else rank[0]
        A = np.column_stack([cols[best], cols[partner]])
        keep_dev = split == 0
        valid = np.isfinite(A).all(1) & (y >= 0)
        Xtr = A[keep_dev & valid]; ytr = y[keep_dev & valid]
        Xte = A[(split == 1) & valid]; yte = y[(split == 1) & valid]
        _, a_tr, a_te = _logit_fit(Xtr, ytr, Xte, yte)
        Xall = np.column_stack([cols[f] for f in combo])
        valid2 = np.isfinite(Xall).all(1) & (y >= 0)
        w, a2_tr, a2_te = _logit_fit(Xall[keep_dev & valid2], y[keep_dev & valid2],
                                     Xall[(split == 1) & valid2], y[(split == 1) & valid2])
        mk["combination"] = dict(
            target="lab5(5분 내 +5%) · Fixed-decision 표본",
            single_oos_auc={f: (round(v, 4) if v else None) for f, v in single.items()},
            best_single=best,
            pair_with_second=dict(features=[best, partner],
                              oos_auc=round(a_te, 4) if a_te else None),
            all_five=dict(features=combo, oos_auc=round(a2_te, 4) if a2_te else None),
            delta_vs_best_single=(round(a2_te - single[best], 4)
                                  if a2_te and single[best] else None),
            note="로지스틱(표준화·L2 1e-3) 최소 실험. LightGBM·HDBSCAN 비교는 통합 ML 연구환경에서 수행.")
        out["markets"][mkt] = mk
        if verbose:
            print(f"[p1-2 {mkt}] n2 auc={mk['n2_price_per_tv']['auc_lab5']} "
                  f"combo={mk['combination']['all_five']['oos_auc']}", file=sys.stderr, flush=True)
    return out


# ════════════════════════════════════════════════ P1-3 전체시장 기저율·경제성
def p1_economics(verbose=True) -> dict:
    """P1-3: 전체 시장 기저율 기준 정밀도·고유포착·진입 0/1/5분·TP/SL 선후·비용 반영 기대손익."""
    cases = [dict(market="UP", window=5, conds=[("n2_price_per_tv", ">=", 1.51202)],
                  label="UP W5 n2_price_per_tv≥1.512", budget=10, cooldown_min=30),
             dict(market="KR", window=60, conds=[("breadth5", ">=", 13.0), ("lead_min", "<=", 0.0)],
                  label="KR W60 breadth5≥13 & lead_min≤0", budget=10, cooldown_min=30),
             dict(market="US", window=5, conds=[("n2_price_per_tv", ">=", 2.566845)],
                  label="US W5 n2_price_per_tv≥2.567", budget=10, cooldown_min=30)]
    out = dict(stage="P1-3",
               cost_model="편도 수수료+슬리피지 × 2 (시장 설정값). UP 0.05%+0.10%, KR 0.015%+0.02%+0.15%, US 0%+0.15%.",
               cases=[])
    colmap = dict(n2_price_per_tv="n2", breadth5="breadth5", lead_min="lead", log_tv60="logtv",
                  ret5="ret5", ret60="ret60", up_frac10="upf", atr60="atr60")
    for cs in cases:
        mkt, Wk = cs["market"], cs["window"]
        cfg = MARKETS[mkt]
        led = {k: v for k, v in np.load(SCR / f"fd_ledger_{mkt}.npz", allow_pickle=True).items()}
        days = [str(x) for x in led["days"]]
        dayk = led["day"]
        mask = np.ones(len(dayk), bool)
        for f, op, thr in cs["conds"]:
            v = led[colmap[f]].astype(np.float64)
            v = np.nan_to_num(v, nan=(-9e9 if op == ">=" else 9e9))
            mask &= (v >= thr) if op == ">=" else (v <= thr)
        lab = led[f"lab{Wk}"].astype(np.int64)
        ok = lab >= 0
        base = float((lab[ok] == 1).mean()) if ok.any() else None
        sig = mask & ok
        n_sig = int(sig.sum())
        lab_s = lab[sig]
        prec = float((lab_s == 1).mean()) if n_sig else None
        cost = 2.0 * (cfg["fee"] + cfg["slip"])
        res = dict(**cs, n_rows=int(len(dayk)), n_signals=n_sig,
                   signals_per_day=round(n_sig / max(len(set(dayk.tolist())), 1), 2),
                   base_rate=round(base, 5) if base else None,
                   precision=round(prec, 5) if prec else None,
                   precision_lift=(round(prec / base, 2) if prec and base else None),
                   base_tp_first=round(float((led["first"][ok] == 1).mean()), 5) if ok.any() else None,
                   signal_tp_first=round(float((led["first"][sig] == 1).mean()), 5) if n_sig else None,
                   signal_sl_first=round(float((led["first"][sig] == -1).mean()), 5) if n_sig else None,
                   ambiguous_share=round(float(led["ambig"][sig].mean()), 4) if n_sig else None,
                   unique_vs_existing=dict(
                       share_without_any_trigger=round(float((led["anytrig"][sig] == 0).mean()), 4) if n_sig else None,
                       precision_without_trigger=(round(float((lab[sig & (led['anytrig'] == 0)] == 1).mean()), 5)
                                                  if (sig & (led["anytrig"] == 0)).any() else None),
                       precision_with_trigger=(round(float((lab[sig & (led['anytrig'] == 1)] == 1).mean()), 5)
                                               if (sig & (led["anytrig"] == 1)).any() else None)),
                   lead_min_to_tp=(round(float(np.nanmedian(led["t_tp"][sig & (led["first"] == 1)])), 2)
                                   if (sig & (led["first"] == 1)).any() else None),
                   cost_round_trip=round(cost, 5),
                   entry_offsets={})
        for off, key in ((0, "r0"), (1, "r1"), (5, "r5")):
            r = led[key].astype(np.float64)
            v = r[sig]
            v = v[np.isfinite(v)]
            res["entry_offsets"][str(off)] = dict(
                n=int(len(v)),
                mean_gross=round(float(v.mean()), 5) if len(v) else None,
                mean_net=round(float(v.mean() - cost), 5) if len(v) else None,
                median_net=round(float(np.median(v) - cost), 5) if len(v) else None,
                win_rate_net=round(float((v - cost > 0).mean()), 4) if len(v) else None)
        # 운영형: 일 예산·종목 쿨다운(경보 시각 기준) 적용 후 집행분
        order = np.argsort(led["dec"][sig], kind="stable")
        idx = np.flatnonzero(sig)[order]
        last_by_sym = {}
        per_day = {}
        exec_rows = []
        for r in idx:
            d = int(dayk[r]); s = int(led["sid"][r]); t = int(led["dec"][r])
            if per_day.get(d, 0) >= cs["budget"]:
                continue
            if s in last_by_sym and t - last_by_sym[s] < cs["cooldown_min"] * 60:
                continue
            last_by_sym[s] = t
            per_day[d] = per_day.get(d, 0) + 1
            exec_rows.append(r)
        ex = np.array(exec_rows, dtype=np.int64)
        r0 = led["r0"].astype(np.float64)
        res["operating_sim"] = dict(
            budget_per_day=cs["budget"], cooldown_min=cs["cooldown_min"],
            executed=int(len(ex)),
            executed_per_day=round(len(ex) / max(len(set(dayk.tolist())), 1), 2),
            precision=(round(float((lab[ex] == 1).mean()), 5) if len(ex) else None),
            mean_net_r0=(round(float(np.nanmean(r0[ex]) - cost), 5) if len(ex) else None),
            days_used=len(per_day),
            note="예산·쿨다운은 v1 보고 §5.1 의 운영 가정(하루 10건·종목 30분)을 그대로 적용한 근사다.")
        # 실제 수신 지연을 반영한 실효 진입(수신기록 실측 중앙값 → 분 단위 올림)
        p03 = json.loads((SCR / "p03.json").read_text(encoding="utf-8")) if (SCR / "p03.json").exists() else {}
        rc = (p03.get("receipts", {}) or {}).get(mkt, {})
        lag = (rc.get("lag_sec") or {}).get("median") if rc.get("available") else None
        if lag is not None:
            off_eff = int(min(5, max(0, math.ceil(lag / 60.0))))
            eo = res["entry_offsets"].get(str(off_eff)) or res["entry_offsets"].get("5") or {}
            res["latency_adjusted"] = dict(
                receipt_lag_median_sec=lag, effective_entry_offset_min=off_eff,
                mean_net=(eo.get("mean_net")), win_rate_net=(eo.get("win_rate_net")),
                note="수신기록 실측 지연의 중앙값을 분으로 올림한 진입 오프셋. 5분 초과분은 5분으로 절단했다.")
        else:
            res["latency_adjusted"] = dict(receipt_lag_median_sec=None,
                                           note="해당 시장 bar_receipts 가 없어 실효 진입 지연을 실측하지 못했다(추정하지 않음).")
        out["cases"].append(res)
        if verbose:
            print(f"[p1-3 {mkt}W{Wk}] signals={n_sig} prec={prec} base={base} "
                  f"net0={res['entry_offsets'].get('0', {}).get('mean_net')}", file=sys.stderr, flush=True)
    return out


def _p1_part(name, fn, verbose=True):
    """P1 파트별 캐시(각 파트가 300초 셀 안에 들어오게 나눈다)."""
    f = SCR / f"p1_{name}.json"
    if f.exists():
        if verbose:
            print(f"[p1-{name}] 기존 산출물 재사용", file=sys.stderr, flush=True)
        return json.loads(f.read_text(encoding="utf-8"))
    out = fn(verbose)
    f.write_text(json.dumps(out, ensure_ascii=False, indent=1,
                            default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
                 encoding="utf-8")
    return out


def stage_p1(parts=("a", "b", "c"), verbose=True) -> dict:
    out = dict(stage="P1", version=VERSION)
    if "a" in parts:
        out["independence"] = _p1_part("a", p1_independence, verbose)
    if "b" in parts:
        out["features"] = _p1_part("b", p1_features, verbose)
    if "c" in parts:
        out["economics"] = _p1_part("c", p1_economics, verbose)
    prev = {}
    if (SCR / "p1.json").exists():
        prev = json.loads((SCR / "p1.json").read_text(encoding="utf-8"))
    prev.update(out)
    (SCR / "p1.json").write_text(json.dumps(prev, ensure_ascii=False, indent=1,
                                            default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
                                 encoding="utf-8")
    return prev


# ════════════════════════════════════════════════ CLI
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all",
                    choices=["p01", "p02", "p03", "p04", "p1", "p1a", "p1b", "p1c", "all"])
    ap.add_argument("--market", default="ALL")
    a = ap.parse_args()
    global MARKETS_TODO
    MARKETS_TODO = list(MARKETS) if a.market == "ALL" else [a.market]
    if a.stage in ("p01", "all"):
        stage_p01()
    if a.stage in ("p02", "all"):
        stage_p02()
    if a.stage in ("p03", "all"):
        stage_p03()
    if a.stage in ("p04", "all"):
        stage_p04()
    if a.stage == "p1a":
        stage_p1(parts=("a",))
    elif a.stage == "p1b":
        stage_p1(parts=("b",))
    elif a.stage == "p1c":
        stage_p1(parts=("c",))
    elif a.stage in ("p1", "all"):
        stage_p1()


if __name__ == "__main__":
    main()
