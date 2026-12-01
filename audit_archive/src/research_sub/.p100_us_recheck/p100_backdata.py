#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""100차 백데이터 조립 — recheck.json + events.json + pooled_events.json → 평가 요약 JSON."""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, "<WORKSPACE>/research/.p97")
from p97_search import apply_conds, select_production, dstr_of, J_PRIMARY  # noqa: E402

BASE = "<WORKSPACE>/research/.p100_us_recheck"
KEYS = ("ts", "sym", "day", "tod", "net", "lab0", "symbols", "F", "X")
R = json.load(open(f"{BASE}/recheck.json"))
EV = json.load(open(f"{BASE}/events.json"))
SEX = json.load(open(f"{BASE}/symbol_ex.json"))
conds = R["conds"]
Po = {k: np.load("<WORKSPACE>/research/.p97/panel_US.npz")[k] for k in KEYS}
Pn = {k: np.load(f"{BASE}/panel_US.npz")[k] for k in KEYS}
dso = dstr_of(Po["day"])
oos_m = dso >= json.load(open("<WORKSPACE>/research/.p97/p97_spec.json"))["splits"]["US"]["oos_start"]
sel_o = select_production(np.flatnonzero(apply_conds(Po, conds, oos_m)), Po["sym"], Po["ts"], Po["day"])
sel_n = select_production(np.flatnonzero(apply_conds(Pn, conds, np.ones(len(Pn["ts"]), bool))),
                          Pn["sym"], Pn["ts"], Pn["day"])
vo = Po["net"][sel_o, J_PRIMARY]
symo = np.array([str(Po["symbols"][Po["sym"][r]]) for r in sel_o])
vn = Pn["net"][sel_n, J_PRIMARY]


def _ev(P, sel, gap=3600):
    df = pd.DataFrame({"sym": [str(P["symbols"][P["sym"][r]]) for r in sel], "ts": P["ts"][sel],
                       "net": P["net"][sel, J_PRIMARY], "day": P["day"][sel]}).sort_values(["sym", "ts"])
    df["new"] = df.groupby("sym")["ts"].diff().fillna(1e9) > gap
    df["ev"] = df.groupby("sym")["new"].cumsum()
    return df.groupby(["sym", "day", "ev"]).agg(n=("net", "size"), net=("net", "mean")).reset_index()


def _evstats(g):
    v = g["net"].to_numpy()
    rng = np.random.default_rng(100)
    bs = v[rng.integers(0, len(v), (20000, len(v)))].mean(1)
    srt = np.sort(v)[::-1]
    return dict(n_events=int(len(v)), n_trades=int(g["n"].sum()), mean=round(float(v.mean()), 4),
                median=round(float(np.median(v)), 4), win=round(float((v > 0).mean()), 4),
                ex_top1=round(float(srt[1:].mean()), 4), ex_top3=round(float(srt[3:].mean()), 4),
                ci_trade_like=[round(float(np.percentile(bs, 2.5)), 4), round(float(np.percentile(bs, 97.5)), 4)],
                top5=[[r.sym, round(float(r.net), 2)] for r in g.sort_values("net", ascending=False).head(5).itertuples()])


PEV = dict(pooled_event_level=_evstats(pd.concat([_ev(Po, sel_o), _ev(Pn, sel_n)])))
json.dump(PEV, open(f"{BASE}/pooled_events.json", "w"), ensure_ascii=False, indent=1, default=str)
tot = float(vo.sum() + vn.sum())
lw = symo == "LVWR"
bn = np.isin(symo, ["BNAI"])
keep = ~(lw | bn)
day_of = {}
for d in np.unique(np.r_[Po["day"][sel_o], Pn["day"][sel_n]]):
    v = np.r_[vo[Po["day"][sel_o] == d], vn[Pn["day"][sel_n] == d]]
    day_of[str(int(d))] = dict(n=int(len(v)), mean=round(float(np.nanmean(v)), 4),
                               sum_pts=round(float(np.nansum(v)), 2))

out = dict(
    title="P100 — US P97 보류 후보(pull_dh05+daypos70+vcontract30) 신규 세션 재검증 실측 백데이터",
    generated_at_kst=pd.Timestamp.now(tz="Asia/Seoul").isoformat(timespec="seconds"),
    report="research/reports/p100_us_candidate_recheck_20261128.md",
    candidate=dict(name=R["candidate"], conds=conds, thr=R["thr"], frozen=R["frozen"],
                   note="P97 산출물의 조건·임계·진입(E5)·청산(h60 종가)·비용(0.1999% 왕복)·선택규칙을 그대로 고정. 재탐색·재튜닝 0."),
    data_window=dict(
        old_oos="ET 2026-11-23 · 11-24 · 11-25 (P97 panel_US.npz)",
        new="ET 2026-11-27 반일장 09:30~13:00 (KST 11-27 23:30~11-28 03:00)",
        no_data_days="ET 2026-11-26 추수감사절 휴장 → 신규 거래일 0",
        new_session_bars=dict(reg_bars=275403, symbols=1615, full_210bar_symbols=267,
                              panel_entry_rows=44734, panel_symbols=2448, panel_segments=771),
        entry_window_et=dict(eligible="10:30~11:53 (60분 워밍업 + 60분 전방창 요구)", share_of_normal_day=0.29),
        cut_epoch=1795640400),
    reproduce_p97=dict(IS=R["reproduce_p97"]["IS"], OOS=R["reproduce_p97"]["OOS"]),
    new_session=R["new_session"],
    window_matched_old=R["window_matched_old"],
    window_rest_old_oos=R["window_rest_old_oos"],
    concentration=dict(
        oos_total_pts=round(float(vo.sum()), 2),
        lvwr=dict(sym="LVWR", trades=int(lw.sum()), sum_pts=round(float(vo[lw].sum()), 2),
                  share=round(float(vo[lw].sum() / vo.sum()), 3),
                  detail=[dict(et=pd.to_datetime(int(Po["ts"][r]), unit="s", utc=True).tz_convert("America/New_York").strftime("%m-%d %H:%M"),
                               net_E5=round(float(Po["net"][r, 2]), 2), net_E1=round(float(Po["net"][r, 0]), 2),
                               tp3=round(float(Po["net"][r, 5]), 2)) for r in sel_o[lw]]),
        day_1124_ex_lvwr=round(float(vo[(Po["day"][sel_o] == 20781) & ~lw].mean()), 4),
        event_level=EV,
        new_session_single_name=dict(sym="BNAI", raw_signals=16, window_et="10:59~11:15",
                                    budget_trades=int(len(sel_n)), share_of_pooled=round(float(vn.sum() / tot), 3)),
        pooled_total_pts=round(tot, 2),
        pooled_ex_lvwr_bnai=dict(trades=int(keep.sum()), mean=round(float(vo[keep].mean()), 4)),
        symbol_exclusion=SEX),
    pooled_4sessions=dict(trade_level=R["pooled_4d"], event_level=PEV["pooled_event_level"], per_day=day_of),
    alpha_vs_beta=R["alpha_vs_beta"], power=R["power"],
    validation=dict(
        rebuild_1125_vs_p97="ET 11-25 재구축 행 164,728건 전건 일치(net·lab0·diag·ent·F·X 최대절대차 0.0). 신규 백필 5,326행 추가 존재",
        reeval_1125_with_today_db=dict(n=20, net=2.0033, note="P97 당시 2.003과 동일 — 패널·수치 안정"),
        new_day_two_builds="ET 11-27 행 44,734건 두 빌드 간 완전 일치(최대절대차 0.0)"),
    verdict=dict(
        decision="기각 — Shadow 관측 등록 가치 없음",
        reasons=[
            "신규 표본이 실제로는 1개 반일장(ET 11-27)뿐이고, 고정 정의(60분 워밍업+60분 전방창) 때문에 진입 가능 창이 10:30~11:53 ET(정상일의 29%)로 잘렸다.",
            "그 창에서 규칙은 BNAI 한 종목에만 16회(10:59~11:15) 발화 → 일 20건 슬롯·30분 쿨다운 후 2건(+6.69%/건) = 독립 사건 1개. CI·상위3건 제외 산출 불가.",
            "신규 세션이 실제로 검증할 수 있는 창(10:30~11:53)의 과거 OOS 성적은 −0.004%/건(n=45, ex-top3 −0.71). 과거 OOS +1.84는 11:54 이후 진입(+3.97/25건)이 만든 것 → 반일장에는 존재할 수 없는 구간.",
            "OOS 3일 +1.84%의 71%가 LVWR 한 종목(11-24 4건, 평균 +19.45%). 사건 단위로 보면 OOS 40사건 평균 +1.55·중앙값 −0.20·승률 47.5%.",
            "4세션 풀링 62건은 LVWR·BNAI 제외 시 +0.58%/건(52건)으로 비용 0.2%를 겨우 넘고, 중앙값은 0 근처 — 표본 SD 6.07로 +0.3% 검출에 약 3,275건(20건/일 약 164세션) 필요."],
        what_would_change_it="사건 단위·종목당 1사건 상한·11:54 이후 창을 사전등록한 별도 실험으로 15세션 이상 전진 관측(승인 필요). 현 후보의 등록은 그 근거가 되지 못한다."),
    boundaries=dict(db_mode="ro(us_history.connect_us, query_only)", db_write=0, live_trading=0, auto_order=0,
                    frozen_strategy_change=0, scheduled_action_change=0, external_send=0,
                    artifacts=["research/.p100_us_recheck/", "research/reports/p100_us_candidate_recheck_20261128.md",
                               "research/evaluation_summaries/p100_us_candidate_recheck_20261128.json"]),
)
os.makedirs("<WORKSPACE>/research/evaluation_summaries", exist_ok=True)
p = "<WORKSPACE>/research/evaluation_summaries/p100_us_candidate_recheck_20261128.json"
json.dump(out, open(p, "w"), ensure_ascii=False, indent=1, default=str)
print("wrote", p, os.path.getsize(p))
print(json.dumps(out["concentration"], ensure_ascii=False, default=str)[:900])
