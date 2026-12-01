#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P113 — P108 청산 틀(TP4~6 · 손절 없음 · 120분) 교체 파일럿 · 실측 집계.

무엇을 재나 (전부 운영 원장 mode=ro · 읽기만)
  1) 표본 커버리지: 교체 전(76,716행·74종목) → 교체 후(141,383행·114종목) 일자별.
  2) 청산 틀 자체의 효과: 조건 없이 **모든 신호 FIFO** 를 잡았을 때 구 틀(TP5/SL3/60) vs
     새 틀(TP4/TP5/TP6 · 손절없음 · 120분) 의 실측 비용 차감 순손익·CI·에피소드 CI.
  3) 기존 watch 18건: 같은 조건을 새 틀에서 다시 평가한 결과(승격/유망/반려).
  4) 손절 없는 틀의 대가: 120분 최대 역행(MAE)·도달 시간(lead)·비용 분포.

산출: research/evaluation_summaries/p113_p108_exit_upgrade_20261129.json
실행: python3 research/p113_p108_exit_pilot.py
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
sys.path.insert(0, os.path.join(WS, "research"))
import p108_engine as E  # noqa: E402

STATE = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state")
DB = os.path.join(STATE, "p108_engine.db")
OUT = os.path.join(WS, "research", "evaluation_summaries", "p113_p108_exit_upgrade_20261129.json")


def kst_now():
    return datetime.now(timezone(timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S")


def ro(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=15)
    c.row_factory = sqlite3.Row
    return c


def main():
    c = ro(DB)
    win = E.choose_window(c, "m1")
    df = E.load_window(c, win["day_lo"], win["day_hi"], "m1")
    days = sorted(int(x) for x in np.unique(df.day_i.values))
    wid = E.window_id_of("m1", days, len(df))
    prep = E._prep(df)
    sym, day, ts, order = prep
    cost = df.cost_pct.values.astype(np.float64)

    out = dict(generated_at=kst_now(), engine=E.ENGINE_VERSION, exit=E.EXIT_VERSION,
               window=dict(id=wid, days=[str(d) for d in days],
                           day_lo=win["day_lo"], day_hi=win["day_hi"], rows=int(len(df)),
                           symbols=int(df.symbol.nunique())),
               exit_spec=dict(hold=E.HOLD, stop=None, tps=[t for _, t in E.EXITS], slots=E.SLOTS,
                              gap_max_min=E.GAP_MAX_MIN, look_span_max_min=E.LOOK_SPAN_MAX_MIN,
                              fwd_cov_min=E.FWD_COV_MIN, entry_max_lag_s=E.ENTRY_MAX_LAG_SEC,
                              census_event=E.CENSUS_EVENT, boot_B=E.BOOT_B))

    # ── 1) 표본 커버리지
    tot_old, sym_old, day_old = 76716, 74, "2026-11-21"
    per_day = []
    for d, g in df.groupby("day_i"):
        per_day.append(dict(day=(datetime(1970, 1, 1) + timedelta(days=int(d))).strftime("%Y-%m-%d"),
                            rows=int(len(g)), symbols=int(g.symbol.nunique()),
                            events5_120=int(g.lab5_120.fillna(0).sum())))
    cov = df.cov120.values.astype(np.float64)
    span = df.span60.values.astype(np.float64)
    out["coverage"] = dict(
        before=dict(rows=tot_old, symbols=sym_old, note="p108/1.1.0 · 121연속봉 요건(90초 공백마다 세션 분리)"),
        after=dict(rows=int(len(df)), symbols=int(df.symbol.nunique()),
                   note="p108/1.2.0 · 3분 이하 공백 병합 + 60봉 폭≤65분 + 전방 120분 관측≥75% + 진입 3분 이내"),
        ratio=dict(rows=round(len(df) / tot_old, 2), symbols=round(df.symbol.nunique() / sym_old, 2)),
        per_day=per_day,
        cov120=dict(mean=round(float(np.nanmean(cov)), 3), p05=round(float(np.nanpercentile(cov, 5)), 3),
                    min=round(float(np.nanmin(cov)), 3)),
        span60=dict(mean=round(float(np.nanmean(span)), 2), p95=round(float(np.nanpercentile(span, 95)), 2),
                    max=round(float(np.nanmax(span)), 2)),
        cost=dict(mean=round(float(cost.mean()), 4), median=round(float(np.median(cost)), 4),
                  measured=int(c.execute("select count(*) from p108_samples where cost_src='measured'"
                                         " and day_i>=? and day_i<=?", (win["day_lo"], win["day_hi"])).fetchone()[0]),
                  fallback=int(c.execute("select count(*) from p108_samples where cost_src='fallback'"
                                         " and day_i>=? and day_i<=?", (win["day_lo"], win["day_hi"])).fetchone()[0])))

    # ── 2) 청산 틀 자체의 효과 (조건 없이 모든 신호 FIFO · 손익비만 비교)
    sel = E._fifo_slots(order, day, ts, sym)
    nd = len(np.unique(day))
    n_oos = max(E.MIN_OOS_DAYS, int(round(nd * E.OOS_FRAC)))
    oos_days = set(np.unique(day)[-n_oos:].tolist())
    mo = np.array([int(d) in oos_days for d in day[sel]])
    s_oos = sel[mo]
    base = {}
    for key, tp in E.EXITS:
        gross = df[f"{key}_gross"].values.astype(np.float64)
        net = gross - cost
        hit = (gross >= tp).astype(np.float64)
        met = E._metrics(sel, hit, net, day, df[f"lead{key[1]}"].values.astype(np.float64),
                         df.c120_pct.values.astype(np.float64) - cost)
        oos = E._metrics(s_oos, hit, net, day, df[f"lead{key[1]}"].values.astype(np.float64))
        ci = E._block_boot(day[s_oos], net[s_oos])
        ep = E._episode_stats(day[s_oos], ts[s_oos], sym[s_oos], net[s_oos])
        base[key] = dict(tp=tp, n=met["n"], prec=met["prec"], mean_net=met["mean_net"],
                         median=met["median"], win=met["win"], oos_n=oos["n"],
                         oos_mean_net=oos["mean_net"], ci_lo=ci[0], ci_hi=ci[1],
                         ep_n=ep["n"], ep_mean=ep["mean"], ep_ci_lo=ep["ci_lo"], ep_ci_hi=ep["ep_ci_hi"]
                         if "ep_ci_hi" in ep else ep.get("ci_hi"),
                         mae_mean=round(float(np.nanmean(df.mae120.values.astype(np.float64))), 3),
                         lead_med=met["lead_med"])
    g60 = df.gross_pct.values.astype(np.float64)
    n60 = df.net_pct.values.astype(np.float64)
    h60 = (g60 >= E.TP * 100).astype(np.float64)
    met60 = E._metrics(sel, h60, n60, day, df.lead_min.values.astype(np.float64))
    oos60 = E._metrics(s_oos, h60, n60, day, df.lead_min.values.astype(np.float64))
    ci60 = E._block_boot(day[s_oos], n60[s_oos])
    ep60 = E._episode_stats(day[s_oos], ts[s_oos], sym[s_oos], n60[s_oos])
    base["legacy_TP5SL3_60"] = dict(tp=5.0, n=met60["n"], prec=met60["prec"], mean_net=met60["mean_net"],
                                    median=met60["median"], win=met60["win"], oos_n=oos60["n"],
                                    oos_mean_net=oos60["mean_net"], ci_lo=ci60[0], ci_hi=ci60[1],
                                    ep_n=ep60["n"], ep_mean=ep60["mean"], ep_ci_lo=ep60["ci_lo"],
                                    ep_ci_hi=ep60.get("ci_hi"),
                                    hold_net=met60["mean_extra"], lead_med=met60["lead_med"])
    out["unconditional_fifo"] = dict(note="조건 없이 시간순 FIFO(일 10건·종목 30분·3슬롯)만 적용 — 청산 틀의 순수 효과",
                                     specs=base)

    # ── 3) 기존 watch 18건 재평가 (구 틀 창에서 watch 였던 후보 → 새 창에서 다시 평가)
    prev = {}
    for r in c.execute("select * from p108_trials where verdict='watch' and window_id<>? order by rowid",
                       (wid,)).fetchall():
        prev[dict(r)["cand_id"]] = dict(r)          # rowid 순 — 마지막(구 틀 최신)이 남는다
    cur = {}
    for r in c.execute("select * from p108_trials where window_id=? order by rowid", (wid,)).fetchall():
        cur[dict(r)["cand_id"]] = dict(r)           # 새 창 최신 평가
    rows = []
    for cid, p in prev.items():
        q = cur.get(cid)
        if not q:
            continue
        rows.append(dict(
            cand_id=cid, conds=json.loads(q["conds_json"]),
            before=dict(mean_net=p["mean_net"], hold_net=p["hold_net"], prec5=p["prec5"],
                        base5=p["base5"], n_sel=p["n_sel"], verdict=p["verdict"]),
            after=dict(verdict=q["verdict"], spec=q["spec"], spec_pass=q["spec_pass"],
                       mean_net=q["mean_net"], prec5=q["prec5"], base5=q["base5"],
                       n_sel=q["n_sel"], ci_lo=q["ci_lo"], ci_hi=q["ci_hi"],
                       ep_mean=q["ep_mean"], ep_ci_lo=q["ep_ci_lo"], ep_ci_hi=q["ep_ci_hi"],
                       n_ep=q["n_ep"], reason=q["reason"], p_value=q["p_value"],
                       alpha_eff=q["alpha_eff"],
                       specs=json.loads(q["specs_json"]) if q["specs_json"] else None)))
    out["watch18"] = dict(
        n=len(rows),
        before_net_mean=round(float(np.mean([r["before"]["mean_net"] for r in rows])), 4),
        after_net_mean=round(float(np.mean([r["after"]["mean_net"] for r in rows])), 4),
        before_hold_mean=round(float(np.mean([r["before"]["hold_net"] for r in rows])), 4),
        after_positive=int(sum(1 for r in rows if (r["after"]["mean_net"] or -9) > 0)),
        before_positive=int(sum(1 for r in rows if (r["before"]["mean_net"] or -9) > 0)),
        verdicts=dict((v, sum(1 for r in rows if r["after"]["verdict"] == v))
                      for v in ("promoted", "watch", "rejected")),
        improved=int(sum(1 for r in rows if (r["after"]["mean_net"] or -9) > (r["before"]["mean_net"] or -9))),
        best=[dict(cand_id=r["cand_id"], spec=r["after"]["spec"], mean_net=r["after"]["mean_net"],
                   ep_ci_lo=r["after"]["ep_ci_lo"], n_ep=r["after"]["n_ep"],
                   reason=r["after"]["reason"])
              for r in sorted(rows, key=lambda x: -(x["after"]["mean_net"] or -9))[:6]],
        rows=rows)

    # ── 4) 회차 실측(운영 엔진)
    st = {}
    try:
        with open(os.path.join(STATE, "p108_status.json"), encoding="utf-8") as f:
            st = json.load(f)
    except Exception:
        pass
    out["engine_round"] = dict(at=st.get("at"), sec=st.get("sec"), engine=st.get("engine"),
                               phases=st.get("phases"), tested=st.get("tested"),
                               promoted=st.get("promoted"), watch=st.get("watch"),
                               rejected=st.get("rejected"), ingest=st.get("ingest"),
                               families={k: {x: v.get(x) for x in ("status", "rows", "tested", "census_sec",
                                                                   "exits")}
                                         for k, v in (st.get("families") or {}).items()})
    # ── 3b) 새 틀에서 승격된 후보
    proms = []
    for r in c.execute("select * from p108_promotions order by promoted_at").fetchall():
        d = dict(r)
        t = c.execute("select * from p108_trials where cand_id=? order by rowid desc limit 1",
                      (d["cand_id"],)).fetchone()
        tt = dict(t) if t else {}
        sp = json.loads(tt.get("specs_json") or "{}")
        proms.append(dict(cand_id=d["cand_id"], conds=json.loads(d["conds_json"]), promoted_at=d["promoted_at"],
                          spec_pass=tt.get("spec_pass"), spec=tt.get("spec"),
                          n_sig=tt.get("n_sig"), n_sel=tt.get("n_sel"), prec5=tt.get("prec5"),
                          base5=tt.get("base5"), p_value=tt.get("p_value"), alpha_eff=tt.get("alpha_eff"),
                          mean_net=tt.get("mean_net"), ci_lo=tt.get("ci_lo"), ci_hi=tt.get("ci_hi"),
                          ep_mean=tt.get("ep_mean"), ep_ci_lo=tt.get("ep_ci_lo"), ep_ci_hi=tt.get("ep_ci_hi"),
                          n_ep=tt.get("n_ep"), oos=json.loads(tt.get("oos_json") or "{}"),
                          specs={k: dict(prec=v["oos"].get("prec"), base=v["base"],
                                         net=v["oos"].get("mean_net"), ci=v["ci_lo"],
                                         ep_ci=v["ep"].get("ci_lo"), n_ep=v["ep"].get("n"),
                                         maker=v.get("oos_maker"),
                                         verdict=v["verdict"], reason=v["reason"])
                                 for k, v in sp.items()}))
    out["promotions"] = dict(n=len(proms), items=proms,
                             caveat=("OOS 는 설계상 마지막 30%(최소 3일)다 — 일(day) 블록 부트스트랩이 "
                                     "3개 블록만으로 돌아 CI 해상도가 거칠고, 승격 3건은 모두 같은 2차 모멘텀 "
                                     "계열(ret_from_open × ret60/ret15/range_pos)이라 독립 발견 3건이 아니다."))
    # ── 3c) 회귀시험 결과(있으면 첨부)
    try:
        with open(os.path.join(WS, "tmp", "p113_test", "result.json"), encoding="utf-8") as f:
            tr = json.load(f)
        out["tests"] = dict(fails=tr.get("fails"), fails_count=tr.get("fails_count"),
                            checks={k: {x: v.get(x) for x in ("status", "windows", "first_cross_mismatch",
                                                              "samples", "cutoff_safe", "cutoff_safe_changed",
                                                              "later_changed", "strong", "no_edge", "ep_ci_lo")}
                                      for k, v in (tr.get("checks") or {}).items()})
    except Exception:
        out["tests"] = None
    # ── 3d) 검증 증거(하트비트 마지막 줄 · 체크 결과)
    try:
        hb = open(os.path.join(STATE, "check_heartbeat.log"), encoding="utf-8").read().strip().splitlines()
        out["verification"] = dict(heartbeat_last=hb[-1] if hb else None,
                                   scheduled_check="scheduled-action check → quiet(exit 1) (수동 3회: 15:37/15:50/15:53 KST)",
                                   daily_report="daily_report_generator.py --json-only → 정상 생성(미발송)")
    except Exception as exc:
        out["verification"] = dict(error=str(exc))
    out["db"] = dict(
        samples=int(c.execute("select count(*) from p108_samples").fetchone()[0]),
        symbols=int(c.execute("select count(distinct symbol) from p108_samples").fetchone()[0]),
        trials=int(c.execute("select count(*) from p108_trials").fetchone()[0]),
        watch_cands=int(c.execute("select count(distinct cand_id) from p108_trials where verdict='watch'").fetchone()[0]),
        promoted=int(c.execute("select count(*) from p108_promotions").fetchone()[0]))
    c.close()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: out[k] for k in ("window", "coverage", "watch18")}, ensure_ascii=False,
                     default=str)[:2500])
    print("saved", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
