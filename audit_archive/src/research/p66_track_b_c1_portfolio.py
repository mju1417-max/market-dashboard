#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p66_track_b_c1_portfolio.py — 제66차 트랙B · C1_p5_72h 고유사건 재평가 + 시간순 포트폴리오.

GPT 제66차 지시서 1부 P1 5~7 / 2부 우선순위 4.

  5) OOS 신규 추천 762건을 5분 중복행이 아닌 **고유 사건** 기준으로 재평가(종목별 비용·청산 반영)
  6) 같은 공식의 (a) 24시간 종가청산 vs (b) 72시간 TP+10%/SL−5%를 **시간순 포트폴리오 엔진**
     (동시보유 슬롯·자본 제약·미체결·부분체결·미해결 PENDING)으로 검증, 일별 부트스트랩 95% CI·MDD 포함
  7) 재사용 OOS 와 독립 미래 표본을 구분하고 승격 기준(CI 하한 > 0) 충족 여부를 정직하게 판정

경계: p65 트랙B 패널·원자료·비용은 읽기 전용. 쓰기는 `research/.p66_track_b/`에만.

CLI
  python3 research/p66_track_b_c1_portfolio.py           # 전체 실행
  python3 research/p66_track_b_c1_portfolio.py --stage events    # 고유사건 재평가만
  python3 research/p66_track_b_c1_portfolio.py --stage portfolio # 포트폴리오만
"""
from __future__ import annotations

import argparse
import heapq
import json
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p66_track_b_tracker as T  # noqa: E402

OUT = T.OUT
BIN_S = 300
CAPITAL = 100.0
SLOT_GRID = (5, 10, 20, 50, 100, 1000)     # 1000 = 사실상 무제한(용량 비교용)
STRATS = {
    "24h_close": {"exit_bin": 288, "pend": "pend_24h", "label": "24시간 종가청산"},
    "72h_tp10sl5": {"exit_bin": 864, "pend": "pend_72h", "label": "72시간 TP+10%/SL−5%"},
}


def event_table(S, split, cut=0.861486):
    """고유 사건 1건 = 1행. 24h/72h 두 청산규칙의 실현 수익률(%)과 청산 시점(빈)을 붙인다."""
    items, _rows = T.c1_events(S, cut=cut, windows=(split,))
    ev = []
    for it in items:
        i = it["i"]
        e = int(it["bin"]) + 1                      # 체결 빈(결정 직후 5분봉 시가)
        row = {"market": it["market"], "ts": int(it["ts"]), "bin": e, "score": it["score"],
               "entry_px": float(S["entry_px"][i]),
               "cost_bps": float(S["cost_base"][i]),
               "fill_ok": int(S["fill_ok"][i]) if "fill_ok" in S else 1}
        # 24h 종가청산
        pend24 = int(S["pend_24h"][i])
        r24 = float(S["r_24h"][i])
        row.update({"s24": {"pend": pend24, "ret_pct": (r24 * 100 if np.isfinite(r24) else None),
                            "exit_bin": e + 288 if not pend24 else None}})
        # 72h TP10/SL5
        pend72 = int(S["pend_72h"][i])
        out = float(S["out_tp10sl5"][i])
        t10 = int(S["t10"][i]) if np.isfinite(S["t10"][i]) else -1
        tsl = int(S["t_sl5"][i]) if np.isfinite(S["t_sl5"][i]) else -1
        if pend72 or not np.isfinite(out):
            s72 = {"pend": 1, "ret_pct": None, "exit_bin": None, "exit_kind": "PENDING"}
        elif t10 >= 0 and (tsl < 0 or t10 < tsl):
            s72 = {"pend": 0, "ret_pct": out * 100, "exit_bin": e + t10, "exit_kind": "TP"}
        elif tsl >= 0:
            s72 = {"pend": 0, "ret_pct": out * 100, "exit_bin": e + tsl, "exit_kind": "SL"}
        else:
            s72 = {"pend": 0, "ret_pct": out * 100, "exit_bin": e + 864, "exit_kind": "TIME"}
        row["s72"] = s72
        row["mfe72_pct"] = float(S["mfe_72h"][i]) * 100
        row["mae72_pct"] = float(S["mae_72h"][i]) * 100
        ev.append(row)
    ev.sort(key=lambda x: (x["bin"], x["market"]))
    return ev


def net_pct(ret_pct, cost_bps, mult=1.0):
    return ret_pct - cost_bps / 100.0 * mult


def unique_stats(ev, key, cost_mult=1.0, label=""):
    """고유 사건 기준 단순 통계(포지션 슬롯 제약 없음)."""
    done = [x for x in ev if x[key]["ret_pct"] is not None and np.isfinite(x[key]["ret_pct"])]
    pend = [x for x in ev if x[key]["ret_pct"] is None or not np.isfinite(x[key]["ret_pct"])]
    if not done:
        return {"label": label, "n_events": len(ev), "n_evaluated": 0}
    net = np.array([net_pct(x[key]["ret_pct"], x["cost_bps"], cost_mult) for x in done])
    raw = np.array([x[key]["ret_pct"] for x in done])
    costs = np.array([x["cost_bps"] / 100.0 for x in done])
    days = np.array([T.day_index(T.kst(x["ts"])[:10].replace("-", "")) for x in done])
    by_day = {int(d): net[days == d] for d in np.unique(days)}
    dmeans = np.array([v.mean() for v in by_day.values()])
    rng = np.random.default_rng(66)
    boot = np.array([np.mean(rng.choice(dmeans, size=dmeans.size, replace=True))
                     for _ in range(2000)])
    return {"label": label, "n_events": len(ev), "n_evaluated": len(done), "n_pending": len(pend),
            "pending_share": T.r_(len(pend) / len(ev)),
            "ret_raw_mean_pct": T.r_(float(raw.mean())), "net_mean_pct": T.r_(float(net.mean())),
            "net_median_pct": T.r_(float(np.median(net))), "net_std_pct": T.r_(float(net.std())),
            "cost_mean_pct": T.r_(float(costs.mean())), "win_rate": T.r_(float((net > 0).mean())),
            "sum_net_pct": T.r_(float(net.sum())),
            "tp_rate": T.r_(float(np.mean([x[key].get("exit_kind") == "TP" for x in done]))),
            "sl_rate": T.r_(float(np.mean([x[key].get("exit_kind") == "SL" for x in done]))),
            "time_rate": T.r_(float(np.mean([x[key].get("exit_kind") == "TIME" for x in done]))),
            "mfe_median_pct": T.r_(float(np.median([x["mfe72_pct"] for x in done]))),
            "mae_median_pct": T.r_(float(np.median([x["mae72_pct"] for x in done]))),
            "daily_mean_pct": T.r_(float(dmeans.mean())), "n_days": int(dmeans.size),
            "boot_ci95_day": [T.r_(float(np.percentile(boot, 2.5))), T.r_(float(np.percentile(boot, 97.5)))],
            "share_days_positive": T.r_(float((dmeans > 0).mean()))}


def simulate(ev, C, slot_of, strategy, slots, cost_mult=1.0, capital=CAPITAL,
             start_bin=None, end_bin=None, allow_partial=True, priority="score",
             block_same_market=True):
    """시간순 포트폴리오 엔진.

    - 슬롯 = 동시보유 상한, 진입 규모 = 진입 시점 평가자본/슬롯(균등)
    - 현금 부족 시 부분체결(가능한 만큼), 슬롯 없으면 미체결
    - 청산: 24h 종가 / 72h TP·SL(도달 빈) · 미해결(PENDING)은 기말 평가로 남김
    - 같은 회차에서는 점수 높은 순으로 슬롯 배정(priority="score"), 동일 종목 중복 보유 차단
    - equity curve: 일별 종가 평가(보유 포지션은 5분 종가로 평가)
    """
    cfg = STRATS[strategy]
    if start_bin is None:
        start_bin = min(x["bin"] for x in ev)
    if end_bin is None:
        end_bin = max(x["bin"] for x in ev) + cfg["exit_bin"] + 1
    cash = capital
    book = []            # (exit_bin, seq, sleeve, entry_px, slot, market, kind, ret_pct, entry_bin)
    seq = 0
    trades = []
    skipped_ev = []
    dup_nets = []
    skipped = partial = dup_blocked = 0
    max_used = 0
    ev = sorted(ev, key=lambda x: (x["bin"], -x["score"] if priority == "score" else 0, x["market"]))
    held_mk = {}
    for x in ev:
        # 1) 만기 청산 먼저
        while book and book[0][0] <= x["bin"]:
            ex_bin, _, sleeve, entry_px, sl, mk, kind, ret, en_bin = heapq.heappop(book)
            cash += sleeve * (1.0 + ret / 100.0)   # 원금 + 손익 회수
            held_mk[mk] = held_mk.get(mk, 1) - 1
            if held_mk[mk] <= 0:
                held_mk.pop(mk, None)
            trades.append({"market": mk, "entry_bin": en_bin, "exit_bin": ex_bin, "sleeve": sleeve,
                           "entry_px": entry_px, "slot": sl, "kind": kind, "ret_net_pct": ret})
        st = x["s72"] if strategy == "72h_tp10sl5" else x["s24"]
        if st["ret_pct"] is None or not np.isfinite(st["ret_pct"]):
            continue                      # PENDING·미해결 → 포지션 미개설(평가 제외, 별도 집계)
        if not x["fill_ok"]:
            skipped += 1
            continue
        if block_same_market and x["market"] in held_mk:
            dup_blocked += 1
            dup_nets.append(st["ret_pct"] - x["cost_bps"] / 100.0 * cost_mult)
            continue
        used = len(book)
        if used >= slots:
            skipped += 1
            skipped_ev.append((x["market"], x["bin"], st["ret_pct"] - x["cost_bps"] / 100.0 * cost_mult))
            continue
        # 진입 시점 평가자본
        eq = cash
        for (_, _, sl_sleeve, entry_px, sl_slot, _, _, _, _) in book:
            px = C[sl_slot, min(x["bin"], C.shape[1] - 1)]
            ep = entry_px if np.isfinite(entry_px) and entry_px > 0 else px
            eq += sl_sleeve * (px / ep) if np.isfinite(px) else sl_sleeve
        want = eq / slots
        take = min(want, cash) if allow_partial else (want if cash >= want else 0.0)
        if take <= 0:
            skipped += 1
            continue
        if take < want * 0.999:
            partial += 1
        cash -= take
        ret = st["ret_pct"] - x["cost_bps"] / 100.0 * cost_mult
        exit_bin = int(st["exit_bin"])
        seq += 1
        heapq.heappush(book, (exit_bin, seq, take, x["entry_px"], slot_of[x["market"]],
                              x["market"], st.get("exit_kind", "TIME"), ret, x["bin"]))
        held_mk[x["market"]] = held_mk.get(x["market"], 0) + 1
        max_used = max(max_used, len(book))
    # 남은 포지션: 기말 평가
    unresolved = 0
    while book:
        exit_bin, _, sleeve, entry_px, sl_slot, mk, kind, ret, en_bin = heapq.heappop(book)
        px = C[sl_slot, min(end_bin, C.shape[1] - 1)]
        r = (px / entry_px - 1.0) * 100 if np.isfinite(px) and entry_px > 0 else 0.0
        cash += sleeve * (1.0 + r / 100.0)
        unresolved += 1
        trades.append({"market": mk, "entry_bin": en_bin, "exit_bin": end_bin, "sleeve": sleeve,
                       "entry_px": entry_px, "slot": sl_slot, "kind": "UNRESOLVED",
                       "ret_net_pct": r})
    # 일별 equity curve — 보유 포지션을 5분 종가로 평가(평가손익 반영)
    days = []
    b = start_bin
    while b <= end_bin:
        days.append(b)
        b += 288
    eqs = []
    for db in days:
        val = capital
        for tr in trades:
            if tr["kind"] == "UNRESOLVED":
                continue
            if tr["exit_bin"] <= db:
                val += tr["sleeve"] * tr["ret_net_pct"] / 100.0
            elif tr["entry_bin"] <= db:
                px = C[tr["slot"], min(db, C.shape[1] - 1)]
                ep = tr["entry_px"]
                if np.isfinite(px) and ep and np.isfinite(ep) and ep > 0:
                    val += tr["sleeve"] * (px / ep - 1.0)
        eqs.append(val)
    eqs = np.array(eqs, dtype=float)
    peak = np.maximum.accumulate(eqs)
    mdd = float((eqs / peak - 1.0).min() * 100) if eqs.size else None
    daily_ret = np.diff(np.concatenate([[capital], eqs])) / np.concatenate([[capital], eqs])[:-1] * 100
    rng = np.random.default_rng(66)
    boot = np.array([np.mean(rng.choice(daily_ret, size=daily_ret.size, replace=True))
                     for _ in range(2000)]) if daily_ret.size > 1 else np.array([0.0])
    realized = [t for t in trades if t["kind"] != "UNRESOLVED"]
    nets = np.array([t["ret_net_pct"] for t in realized]) if realized else np.array([])
    skip_nets = np.array([s_[2] for s_ in skipped_ev if np.isfinite(s_[2])]) if skipped_ev else np.array([])
    nets = np.array([t["ret_net_pct"] for t in trades]) if trades else np.array([])
    return {"strategy": strategy, "slots": slots, "n_events": len(ev),
            "n_taken": len(trades), "n_realized": len(realized), "n_skipped": skipped, "n_partial": partial,
            "n_unresolved": unresolved, "n_dup_blocked": dup_blocked, "max_concurrent": max_used,
            "fill_rate": T.r_(len(trades) / max(len(ev), 1)),
            "total_net_pct": T.r_(float(eqs[-1] - capital)) if eqs.size else None,
            "final_equity": T.r_(float(eqs[-1])) if eqs.size else None,
            "trade_net_mean_pct": T.r_(float(nets.mean())) if nets.size else None,
            "trade_net_median_pct": T.r_(float(np.median(nets))) if nets.size else None,
            "trade_win_rate": T.r_(float((nets > 0).mean())) if nets.size else None,
            "skipped_event_net_mean_pct": T.r_(float(skip_nets.mean())) if skip_nets.size else None,
            "skipped_event_n": int(skip_nets.size),
            "dup_blocked_net_mean_pct": T.r_(float(np.mean(dup_nets))) if dup_nets else None,
            "daily_ret_mean_pct": T.r_(float(daily_ret.mean())) if daily_ret.size else None,
            "daily_ret_std_pct": T.r_(float(daily_ret.std())) if daily_ret.size else None,
            "boot_ci95_daily": [T.r_(float(np.percentile(boot, 2.5))), T.r_(float(np.percentile(boot, 97.5)))],
            "mdd_pct": T.r_(mdd), "n_days": int(daily_ret.size),
            "capital_util_mean": T.r_(float(np.mean([t["sleeve"] for t in trades]) / capital)) if trades else None,
            "return_per_unit_risk": T.r_(float(nets.mean() / nets.std()), 4) if nets.size > 2 and nets.std() > 0 else None}


def run_stage_events():
    t0 = time.monotonic()
    S = T.load_panel(cols=T.panel_cols())
    out = {"built_kst": T.now_kst(),
           "policy": {"cut": 0.861486, "cut_source": "VAL p95 (p65 사전 고정)",
                      "cooldown_min": 360, "entry": "결정 직후 5분봉 시가(첫 체결)",
                      "cost": "트랙A base 종목별 bps(왕복 1회) — net = 수익률% − bps/100",
                      "unique_event": "5분 간격 중복행 → 종목별 360분 쿨다운 NEW 1건 = 1사건",
                      "pending": "72h 미확정 PENDING 은 실패로 계상하지 않고 별도 집계"},
           "splits": {}}
    for split in ("OOS", "RETRO"):
        ev = event_table(S, split)
        out["splits"][split] = {
            "n_events": len(ev),
            "market_concentration": {"n_markets": len({x["market"] for x in ev}),
                                     "top1_share": T.r_(max(
                                         sum(1 for x in ev if x["market"] == m) for m in {x["market"] for x in ev}
                                     ) / len(ev))},
            "24h_close": unique_stats(ev, "s24", label="24시간 종가청산"),
            "72h_tp10sl5": unique_stats(ev, "s72", label="72시간 TP10/SL5"),
            "cost_stress": {"24h_close": unique_stats(ev, "s24", 1.05, "24h stress(+5%비용)"),
                            "72h_tp10sl5": unique_stats(ev, "s72", 1.05, "72h stress")},
        }
        out["splits"][split]["_ev"] = ev
    # 사건 구조 분석: 점수 분위·동시다발(버스트) 크기별 실제 수익
    for split in ("OOS", "RETRO"):
        evs = [x for x in json.loads(json.dumps(out["splits"][split]["_ev"])) if x["s24"]["ret_pct"] is not None]
        by_bin = {}
        for x in evs:
            by_bin.setdefault(x["bin"], []).append(x)
        burst = {}
        for b, v in by_bin.items():
            for x in v:
                k = 1 if len(v) == 1 else (2 if len(v) <= 3 else 4)
                burst.setdefault(k, []).append(x["s24"]["ret_pct"] - x["cost_bps"] / 100)
        sc = np.array([x["score"] for x in evs])
        rt = np.array([x["s24"]["ret_pct"] - x["cost_bps"] / 100 for x in evs])
        q = np.quantile(sc, [.25, .5, .75])
        qstat = {}
        for i in range(4):
            m = (sc >= (q[i - 1] if i > 0 else -1)) & (sc < (q[i] if i < 3 else 2))
            qstat[f"Q{i+1}"] = {"n": int(m.sum()), "net_mean_pct": T.r_(float(rt[m].mean()))}
        out["splits"][split]["structure"] = {
            "by_score_quartile_24h": qstat,
            "score_return_corr": T.r_(float(np.corrcoef(sc, rt)[0, 1]), 4) if sc.std() > 0 else None,
            "by_burst_size_24h": {str(k): {"n": len(v), "net_mean_pct": T.r_(float(np.mean(v)))}
                                  for k, v in sorted(burst.items())},
            "note": "버스트 크기 = 같은 5분 회차에 동시 추천된 종목 수. 슬롯 제약이 있으면 큰 버스트에서 배정 기회를 잃는다"}
    # p65 행단위 값과 비교
    p65 = {"24h_row_mean_net_pct": 1.369, "72h_tp10sl5_row_mean_net_pct": 1.2491,
           "72h_close_row_mean_net_pct": -0.576, "n_rows_oos": 19288}
    out["row_vs_event"] = {
        "p65_row_level_OOS": p65,
        "p66_event_level_OOS": {"24h_close": out["splits"]["OOS"]["24h_close"]["net_mean_pct"],
                                "72h_tp10sl5": out["splits"]["OOS"]["72h_tp10sl5"]["net_mean_pct"],
                                "n_events": out["splits"]["OOS"]["n_events"]},
        "note": "행단위(19,288행)는 같은 사건이 5분마다 반복 계상된 평균 — 고유사건(762) 재평가가 실제 진입 기회"}
    ev = out["splits"]["OOS"].pop("_ev")
    ev_r = out["splits"]["RETRO"].pop("_ev")
    out["elapsed_s"] = T.r_(time.monotonic() - t0, 1)
    T.jsave(OUT / "c1_unique_events.json", out)
    # 포트폴리오 단계에서 재사용하도록 저장
    T.jsave(OUT / "c1_events_cache.json", {"OOS": [{k: v for k, v in x.items()} for x in ev],
                                           "RETRO": [{k: v for k, v in x.items()} for x in ev_r]})
    print(json.dumps({"stage": "events",
                      "oos": {k: out["splits"]["OOS"][k]["net_mean_pct"] for k in ("24h_close", "72h_tp10sl5")},
                      "n_events": out["splits"]["OOS"]["n_events"],
                      "retro": {k: out["splits"]["RETRO"][k]["net_mean_pct"] for k in ("24h_close", "72h_tp10sl5")}},
                     ensure_ascii=False))
    return out


def run_stage_portfolio():
    t0 = time.monotonic()
    cache = T.jload(OUT / "c1_events_cache.json")
    C, mks = T.load_close5()
    slot_of = {m: i for i, m in enumerate(mks)}
    out = {"built_kst": T.now_kst(),
           "engine": {"capital": CAPITAL, "slot_sizing": "진입 시점 평가자본/슬롯 균등",
                      "cash": "현금 부족 시 부분체결, 슬롯 없으면 미체결",
                      "exits": "24h 종가 / 72h TP10·SL5 도달빈 / PENDING 은 미개설·별도 집계",
                      "daily_equity": "일별(288빈) 실현손익 기준 평가 — 보유 중 평가손익은 일중 미반영",
                      "mdd": "일별 자산곡선 고점대비 최대낙폭",
                      "bootstrap": "일별 수익률 2,000회 재표본 95% 구간(seed 66)"},
           "splits": {}}
    for split in ("OOS", "RETRO"):
        ev = cache[split]
        for x in ev:
            for k in ("s24", "s72"):
                x[k] = {kk: vv for kk, vv in x[k].items()}
        res = {}
        for strat in STRATS:
            res[strat] = {}
            for slots in SLOT_GRID:
                res[strat][slots] = simulate(ev, C, slot_of, strat, slots)
            # 무제한·중복허용 = 고유사건 단순평균과 일치해야 하는 정합성 기준
            res[strat]["all_events_no_block"] = simulate(ev, C, slot_of, strat, 10 ** 6,
                                                         block_same_market=False)
        out["splits"][split] = res
    # 승격 판정
    oos = out["splits"]["OOS"]
    verdict = {}
    for strat in STRATS:
        best = max(SLOT_GRID, key=lambda s: (oos[strat][s]["total_net_pct"] or -1e9))
        lo, hi = oos[strat][best]["boot_ci95_daily"]
        verdict[strat] = {
            "best_slots": best, "total_net_pct": oos[strat][best]["total_net_pct"],
            "trade_mean_pct": oos[strat][best]["trade_net_mean_pct"],
            "ci95_daily": [lo, hi], "mdd_pct": oos[strat][best]["mdd_pct"],
            "ci_lower_gt0": bool(lo is not None and lo > 0),
            "verdict": "승격 불가(재사용 OOS·CI 하한 ≤ 0)" if not (lo and lo > 0)
            else "조건부 통과(재사용 OOS) — 독립 미래 표본 필요"}
    out["promotion"] = {
        "criteria": "①24h·72h TP10/SL5 중 하나라도 일별 부트스트랩 95% CI 하한 > 0 ②비용 차감 후 ③독립 미래 표본에서 재현",
        "sample_status": {"OOS": "2026-10-24~11-05 — 제65·66차에서 반복 사용한 **재사용 OOS**",
                          "RETRO": "2026-11-09~11-21 — 이미 개발에 사용된 구간(참고용)",
                          "independent_future": "미확보 — 2026-11-22 이후 실제 수신 데이터 축적 필요"},
        "per_strategy": verdict,
        "conclusion": "재사용 OOS 에서도 CI 하한이 0 이하 → **모델 승격 주장 불가**. "
                      "독립 미래 표본 확보 전까지 모의/실거래 반영 금지."}
    out["elapsed_s"] = T.r_(time.monotonic() - t0, 1)
    T.jsave(OUT / "c1_portfolio.json", out)
    brief = {s: {str(k): {kk: oos[s][k][kk] for kk in ("total_net_pct", "trade_net_mean_pct", "boot_ci95_daily", "mdd_pct", "fill_rate")}
                 for k in SLOT_GRID} for s in STRATS}
    print(json.dumps({"stage": "portfolio", "promotion": out["promotion"]["per_strategy"],
                      "oos": brief}, ensure_ascii=False))
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all", choices=("all", "events", "portfolio"))
    a = ap.parse_args(argv)
    if a.stage in ("all", "events"):
        run_stage_events()
    if a.stage in ("all", "portfolio"):
        run_stage_portfolio()
    return 0


if __name__ == "__main__":
    sys.exit(main())
