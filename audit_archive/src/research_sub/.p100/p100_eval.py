#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""100차 — US P97 최근접 후보(pull_dh05+daypos70+vcontract30) 신규 세션 재검증.

고정(freeze): 조건·임계·진입(E5)·청산(h60)·비용·선택규칙(일 20건 FIFO + 종목 30분 쿨다운)은
P97 산출물(candidate.json)에서 그대로 읽는다. 재탐색·재튜닝 없음.

평가 구간
  · OLD OOS : P97 당시 OOS 3일(ET 11-23·11-24·11-25) = panel_US.npz
  · NEW     : P97 컷오프 이후 신규 세션(ET 11-27, 반일장) = panel_US.npz(.p100)
산출: research/.p100/recheck.json
경계: 전부 읽기 전용. 운영 DB/예약/원장 수정 0.
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
sys.path.insert(0, os.path.join(WS, "research", ".p97"))
from p97_search import (col, select_production, block_ci, metrics, dstr_of,  # noqa: E402
                        apply_conds, J_PRIMARY, BUDGET, COOLDOWN)
from p97_candidate import profile  # noqa: E402

OUT = os.path.join(WS, "research", ".p100")
P97 = os.path.join(WS, "research", ".p97")
CAND = "pull_dh05+daypos70+vcontract30"
WINDOW = (630, 714)   # ET 분 기준 10:30~11:53 (반일장에서 진입 가능한 창과 동일)


def load_panel(path):
    d = np.load(path)
    return {k: d[k] for k in d.files}


def trade_boot(v, B=20000, seed=100, q=(2.5, 97.5)):
    """건 단위 부트스트랩(일 블록이 1~3일뿐일 때의 보조 지표)."""
    v = np.asarray([x for x in v if np.isfinite(x)], float)
    if len(v) < 5:
        return dict(n=int(len(v)), mean=None, lo=None, hi=None, t=None)
    rng = np.random.default_rng(seed)
    m = v[rng.integers(0, len(v), (B, len(v)))].mean(1)
    lo, hi = np.percentile(m, q)
    t = float(v.mean() / (v.std(ddof=1) / np.sqrt(len(v)))) if v.std(ddof=1) > 0 else None
    p = float((m <= 0).mean())
    return dict(n=int(len(v)), mean=round(float(v.mean()), 4), lo=round(float(lo), 4),
                hi=round(float(hi), 4), t=round(t, 2) if t is not None else None,
                p_le0=round(min(p, 1 - p) * 2, 4))


def block_eval(P, conds, day_mask, label, budget=True):
    rows = np.flatnonzero(apply_conds(P, conds, day_mask))
    if len(rows) == 0:
        return dict(label=label, raw_n=0)
    sel = select_production(rows, P["sym"], P["ts"], P["day"]) if budget else rows
    m = metrics(P["net"], P["lab0"], P["day"], sel)
    if m is None:
        return dict(label=label, raw_n=int(len(rows)), budget=None)
    m["ci_block"] = block_ci(P["net"][:, J_PRIMARY], P["day"], sel)
    m["ci_trade"] = trade_boot(P["net"][sel, J_PRIMARY])
    m["raw_n"] = int(len(rows))
    m["budget_n"] = int(len(sel))
    m["days_list"] = sorted(str(x) for x in np.unique(P["day"][sel]))
    return dict(label=label, **m)


def day_universe(P, day_mask, label):
    """같은 날(구간) 우주 전체 기준선 — 규칙이 시장 베타인지 알파인지 분리."""
    net = P["net"][day_mask, J_PRIMARY]
    lab0 = P["lab0"][day_mask, 1]
    days = np.unique(P["day"][day_mask])
    per = {}
    for d_ in days:
        mm = day_mask & (P["day"] == d_)
        per[str(d_)] = dict(uni_net_E5=round(float(np.nanmean(P["net"][mm, J_PRIMARY])), 4),
                            uni_med=round(float(np.nanmedian(P["net"][mm, J_PRIMARY])), 4),
                            uni_prec3=round(float(P["lab0"][mm, 1].mean()), 4),
                            n=int(mm.sum()))
    return dict(label=label, overall=dict(uni_net_E5=round(float(np.nanmean(net)), 4),
                                          uni_med=round(float(np.nanmedian(net)), 4),
                                          uni_prec3=round(float(lab0.mean()), 4)),
                per_day=per)


def main():
    spec = json.load(open(os.path.join(P97, "p97_spec.json")))
    cand = json.load(open(os.path.join(P97, "candidate.json")))["US"][CAND]
    conds = cand["conds"]
    Po = load_panel(os.path.join(P97, "panel_US.npz"))
    Pn = load_panel(os.path.join(OUT, "panel_US.npz"))
    res = dict(candidate=CAND, conds=conds, thr=cand["thr"],
               frozen=dict(entry="E5(t+5 시가)", exit="60분 종가", cost_rt_pct=0.1999,
                           budget=f"일 {BUDGET}건 FIFO + 종목 {int(COOLDOWN/60)}분 쿨다운",
                           source="p97 candidate.json — 재탐색·재튜닝 없음"))

    dso = dstr_of(Po["day"])
    sp = spec["splits"]["US"]
    is_m = dso <= sp["is_end"]
    oos_m = dso >= sp["oos_start"]

    # ── 0) P97 원래 결과 재현(패널 검증)
    res["reproduce_p97"] = dict(
        IS=block_eval(Po, conds, is_m, "IS(≤11-20)"),
        OOS=block_eval(Po, conds, oos_m, "OOS(11-23~25)"))

    # ── 1) 신규 세션(11-27 반일장)
    ds_new = dstr_of(Pn["day"])
    new_m = np.ones(len(ds_new), bool)
    res["new_session"] = dict(
        date=sorted(set(ds_new.tolist())),
        budget=block_eval(Pn, conds, new_m, "NEW(11-27)"),
        all_signals=block_eval(Pn, conds, new_m, "NEW(11-27) 전량", budget=False),
        universe=day_universe(Pn, new_m, "NEW(11-27)"),
        profile=profile(Pn, np.flatnonzero(apply_conds(Pn, conds, new_m)), "NEW"))

    # 매칭 대조군 2종(같은 날): ①눌림 없이 daypos+vcontract ②눌림만
    alt1 = sorted([[conds[0][0], conds[0][1], conds[0][2]], [c for c in conds if c[0] == "vcontract"][0]])
    alt2 = [c for c in conds if c[0] == "dist_high60"]
    res["new_session"]["control_daypos_vcontract"] = block_eval(Pn, alt1, new_m, "CTRL-A daypos+vcontract")
    res["new_session"]["control_dist_only"] = block_eval(Pn, alt2, new_m, "CTRL-B dist_high60만")

    # ── 2) 창 일치 비교(10:30~11:53 ET) — 신규 반일장과 같은 진입 창에서 과거 성적
    tod_o = Po["tod"]
    win_o = (tod_o >= WINDOW[0]) & (tod_o < WINDOW[1])
    res["window_matched_old"] = dict(
        window_et="10:30~11:53",
        IS=block_eval(Po, conds, is_m & win_o, "IS 창일치"),
        OOS=block_eval(Po, conds, oos_m & win_o, "OOS 창일치"))
    res["full_window_old_oos"] = res["reproduce_p97"]["OOS"]
    # 창 밖(11:54~) 기여
    rest_o = (tod_o >= WINDOW[1]) & (tod_o < 960)
    res["window_rest_old_oos"] = block_eval(Po, conds, oos_m & rest_o, "OOS 창밖")

    # ── 3) 신규 세션 일별/표본 특성
    newp = res["new_session"]["budget"]
    rows_new = np.flatnonzero(apply_conds(Pn, conds, new_m))
    sel_new = select_production(rows_new, Pn["sym"], Pn["ts"], Pn["day"])
    v = Pn["net"][sel_new, J_PRIMARY]
    order = np.argsort(v)[::-1]
    srt = v[order]
    tot = float(np.nansum(v))
    res["new_session"]["trade_detail"] = dict(
        n=int(len(sel_new)), total_pnl_pts=round(tot, 3),
        top1_share=round(float(srt[0] / tot), 3) if tot else None,
        top3_sum=round(float(np.nansum(srt[:3])), 3),
        top3_share=round(float(np.nansum(srt[:3]) / tot), 3) if tot else None,
        ex_top3=round(float(np.nanmean(srt[3:])), 4) if len(srt) > 3 else None,
        ex_top1=round(float(np.nanmean(srt[1:])), 4) if len(srt) > 1 else None,
        median=round(float(np.nanmedian(v)), 4),
        sd=round(float(np.nanstd(v, ddof=1)), 4) if len(v) > 1 else None,
        win=round(float(np.mean(v > 0)), 4),
        max=round(float(np.nanmax(v)), 3), min=round(float(np.nanmin(v)), 3),
        tod_hist={f"{int(h):02d}": int(((Pn["tod"][sel_new] // 60) == h).sum()) for h in range(24)})
    names = Pn["symbols"]
    top_rows = []
    for j in order[:10]:
        r = sel_new[j]
        top_rows.append(dict(sym=str(names[Pn["sym"][r]]), ts_et=str(pd.to_datetime(int(Pn["ts"][r]), unit="s", utc=True)
                                                            .tz_convert("America/New_York"))[:16],
                             tod_et=f"{Pn['tod'][r]//60:02d}:{Pn['tod'][r]%60:02d}",
                             net=round(float(Pn["net"][r, J_PRIMARY]), 3),
                             net_E1=round(float(Pn["net"][r, 0]), 3),
                             net_E3=round(float(Pn["net"][r, 1]), 3),
                             tp3=round(float(Pn["net"][r, 5]), 3),
                             lab0=[int(Pn["lab0"][r, i]) for i in range(3)]))
    res["new_session"]["trade_detail"]["top10"] = top_rows
    # 종목 집중도
    symc = pd.Series([str(names[Pn["sym"][r]]) for r in sel_new]).value_counts()
    res["new_session"]["trade_detail"]["sym_concentration"] = {k: int(v_) for k, v_ in symc.head(8).items()}

    # ── 4) 4일 풀링(OLD OOS 3일 + NEW 1일) — 거래 단위
    sel_oos = select_production(np.flatnonzero(apply_conds(Po, conds, oos_m)), Po["sym"], Po["ts"], Po["day"])
    v_old = Po["net"][sel_oos, J_PRIMARY]
    v_all = np.concatenate([v_old, v])
    srt_all = np.sort(v_all)[::-1]
    res["pooled_4d"] = dict(
        n=int(len(v_all)), mean=round(float(np.nanmean(v_all)), 4),
        median=round(float(np.nanmedian(v_all)), 4), win=round(float(np.mean(v_all > 0)), 4),
        ex_top3=round(float(np.nanmean(srt_all[3:])), 4),
        ci_trade=trade_boot(v_all),
        per_day=dict(list(res["reproduce_p97"]["OOS"]["per_day"].items()) + list(newp["per_day"].items())),
        days=int(len(set(res["reproduce_p97"]["OOS"]["per_day"]) | set(newp["per_day"]))),
        pos_days=int(sum(1 for x in list(res["reproduce_p97"]["OOS"]["per_day"].values()) + list(newp["per_day"].values()) if x > 0)))

    # ── 5) 규칙 없이 우주 베타만으로도 설명되는가: 일별 규칙−우주 스프레드
    spread = {}
    for d_ in np.unique(Po["day"][oos_m]):
        mm = Po["day"] == d_
        rule_r = [x for x in sel_oos if Po["day"][x] == d_]
        if rule_r:
            spread[str(d_)] = dict(rule=round(float(np.nanmean(Po["net"][rule_r, J_PRIMARY])), 3),
                                   universe=round(float(np.nanmean(Po["net"][mm, J_PRIMARY])), 3))
    d_new = np.unique(Pn["day"])[0]
    spread[str(d_new)] = dict(rule=round(float(np.nanmean(v)), 3),
                              universe=round(float(np.nanmean(Pn["net"][:, J_PRIMARY])), 3))
    res["alpha_vs_beta"] = spread

    # ── 6) 표본검정력 참고(관측 표준편차 기준)
    sd = float(np.nanstd(v_all, ddof=1))
    res["power"] = dict(sd_obs=round(sd, 3),
                        n_for_0_3pct=int(np.ceil(8 * (sd / 0.3) ** 2)),
                        n_for_1pct=int(np.ceil(8 * (sd / 1.0) ** 2)),
                        se_at_4d=round(sd / np.sqrt(len(v_all)), 3))

    json.dump(res, open(os.path.join(OUT, "recheck.json"), "w"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: v for k, v in res.items() if k in ("candidate", "conds")}, ensure_ascii=False))
    for k in ("reproduce_p97", "window_matched_old", "window_rest_old_oos"):
        print("--", k, json.dumps(res[k], ensure_ascii=False, default=str)[:1200])
    print("-- NEW budget:", json.dumps({kk: vv for kk, vv in newp.items() if kk not in ("trade_detail",)}, ensure_ascii=False, default=str))
    print("-- NEW detail:", json.dumps(res["new_session"]["trade_detail"], ensure_ascii=False, default=str))
    print("-- pooled:", json.dumps(res["pooled_4d"], ensure_ascii=False, default=str))
    print("-- alpha/beta:", json.dumps(res["alpha_vs_beta"], ensure_ascii=False, default=str))
    print("-- power:", res["power"])
    print("done")


if __name__ == "__main__":
    main()
