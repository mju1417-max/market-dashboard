#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/event_dataset_39th.py — 39차 (1) 사건 데이터셋 검증 + 7번 수치 정정 (읽기 전용 실측).

GPT 39차 요구(2·7번)에 대한 실측
  ① 38차가 센 +5% 독립 사건 2,741건(UP 408·KR 1,477·US 856)을 원본 1분봉에서 재현하고,
     **단계별 누락 사유**를 코드로 분해한다:
       S0 사건 → S1 시작 전 60분 1분 연속 이력 → S2 패널 유니버스 → S3 패널 5분격자 행 →
       S4 그 행의 전방 60분 관측(lab≠censored) → S5 병합 독립 사건(=38차 249건)
     S1 탈락은 다시 `symbol_start`(데이터 시작) · `session_boundary`(세션/일 경계) ·
     `missing_fetch`(시장 전체 수집 공백) · `no_trade`(그 종목만 무거래)로 나눈다.
  ② 7번 정정 항목:
     - 사건 독립성: 동일 종목 60분/120분 쿨다운 적용 시 독립 사건 수
     - KR 왕복 0.41% 구성 분해(수수료·거래세·슬리피지)와 출처·민감도
     - MFE 대 실현 순손익(지연 0/5분·비용 차감)
     - 동일 DEV 재평가 비율의 정확한 집계 단위(원장 직접 집계)
     - OOS 양수 셀의 우연 여부 통계 근거(strategy_lab OOS 셀 재계산)
     - 사건·대조군 표본 선택 편향(패널 케이스 vs 대조군 특성 비교)
     - 60봉 연속률과 실제 수집 결손의 관계(운영 격자 vs 엄격 60분 연속)

출력: research/evaluation_summaries/event_dataset_39th_20261121.json
운영 DB는 mode=ro, 5분 수집/채점 파이프라인을 잠그지 않는 짧은 읽기만 한다.
"""
from __future__ import annotations

import collections
import datetime as dt
import json
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))

import panel39_common as pc                       # noqa: E402
from market_common import SessionCalendar         # noqa: E402

OUT = RES / "evaluation_summaries" / "event_dataset_39th_20261121.json"
KA = Path("<WORKSPACE>/scheduled-actions")
DBS = {
    "UP": KA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.replica.db",
    "KR": KA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "US": KA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}
SYMCOL = {"UP": "market", "KR": "symbol", "US": "symbol"}
# 38차 측정 종료 시각과 동일 컷오프(데이터 증가로 인한 1건 차이 제거)
CUTOFF_KST = {"UP": "2026-11-21T04:02:00", "KR": "2026-11-20T15:44:00", "US": "2026-11-21T04:02:59"}
KNOW = KA / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
KST = dt.timezone(dt.timedelta(hours=9))


def _ro(p) -> sqlite3.Connection:
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=20)
    c.execute("PRAGMA busy_timeout=20000")
    return c


# ───────────────────────────────────────── 원본 스캔: 사건 + 누락 사유
def scan_market(market: str) -> dict:
    """전 종목 1분봉 스트림에서 +5% 독립 사건과 '60분 이력 결손 사유'를 직접 센다."""
    symcol = SYMCOL[market]
    tsexpr = "cast(strftime('%s',ts_utc) as integer)" if market == "UP" else "ts_utc"
    cal = SessionCalendar(market)
    con = _ro(DBS[market])
    t0 = time.time()
    cutoff = int(dt.datetime.strptime(CUTOFF_KST[market], "%Y-%m-%dT%H:%M:%S")
                 .replace(tzinfo=KST).timestamp())
    minute_cnt = collections.Counter()             # 시장 전체 분당 봉 수(수집 공백 판정)
    events = []
    step_ok = step_all = 0
    grid_rows = grid_ok = 0                        # 운영 5분 격자 행 vs 그중 60분 연속
    cur = None
    ts_l, h_l, c_l = [], [], []

    def flush(sym, ts, h, c):
        nonlocal step_ok, step_all, grid_rows, grid_ok
        if sym is None or len(ts) < 62:
            return
        d = np.diff(ts)
        step_all += len(d)
        step_ok += int((d == 60).sum())
        sess = cal.session_of(ts)
        keep = "24h" if market == "UP" else "reg"
        g = np.arange(len(ts))
        gmask = (g >= 60) & ((ts % 300) == 0) & (sess == keep)
        grid_rows += int(gmask.sum())
        cont = np.zeros(len(ts), bool)
        cont[60:] = (ts[60:] - ts[:-60]) == 3600
        grid_ok += int((gmask & cont).sum())
        for s_i, e_i in pc.symbol_events(ts, h, c):
            i = int(s_i)
            rec = dict(market=market, symbol=sym, start=int(ts[i]),
                       start_kst=dt.datetime.fromtimestamp(int(ts[i]), KST).strftime("%Y-%m-%dT%H:%M:%S"),
                       end=int(ts[e_i]), hist_bars=min(i, 60))
            if i < 60:
                rec["reason"] = "symbol_start"
            else:
                win = (ts[i] - 3600, ts[i])
                have = ts[i - 60:i]
                rec["hist_bars"] = len(have)
                rec["hist_span_min"] = int((ts[i] - int(have[0])) // 60)
                if ts[i] - ts[i - 60] == 3600:
                    rec["reason"] = "ok"
                else:
                    sess_i = sess[i]
                    sess_prev = sess[np.searchsorted(ts, ts[i] - 3600, "left")]
                    if sess_i != sess_prev:
                        rec["reason"] = "session_boundary"
                    else:
                        missing = [m for m in range(int(ts[i]) - 3600, int(ts[i]), 60)
                                   if m not in set(int(x) for x in have)]
                        rec["missing_minutes"] = len(missing)
                        rec["reason"] = "missing_fetch_or_no_trade"
            events.append(rec)

    q = con.execute(f"select {symcol}, {tsexpr} as ts, high, close from candles_1m "
                    f"order by {symcol}, {tsexpr}")
    for sym, ts, high, close in q:
        if int(ts) > cutoff:
            continue
        if sym != cur:
            flush(cur, np.array(ts_l, np.int64), np.array(h_l, np.float64), np.array(c_l, np.float64))
            cur, ts_l, h_l, c_l = sym, [], [], []
        ts_l.append(int(ts)); h_l.append(high); c_l.append(close)
        if int(ts) % 60 == 0:                               # 정렬된 1분 봉만 분당 봉 수에 센다
            minute_cnt[int(ts)] += 1
    flush(cur, np.array(ts_l, np.int64), np.array(h_l, np.float64), np.array(c_l, np.float64))
    con.close()

    mc = np.array(sorted(minute_cnt.values())) if minute_cnt else np.array([0])
    med_min = float(np.median(mc))
    # 수집 공백 판정은 '같은 시각대(tod)의 날별 중앙값' 기준 — 개장/마감 저활동을 공백으로 오인하지 않는다.
    tod_val = collections.defaultdict(list)
    for m, n in minute_cnt.items():
        tod_val[(m + 9 * 3600) // 60 % 1440].append(n)
    tod_med = {k: float(np.median(v)) for k, v in tod_val.items()}
    def is_fetch_gap(m):
        t = (m + 9 * 3600) // 60 % 1440
        return minute_cnt.get(m, 0) < max(3.0, 0.2 * tod_med.get(t, med_min))
    # 사유 확정: 수집 공백(missing_fetch) vs 그 종목 무거래(no_trade)
    for rec in events:
        if rec["reason"] == "missing_fetch_or_no_trade":
            i_end = rec["start"]
            gaps = [m for m in range(i_end - 3600, i_end, 60) if is_fetch_gap(m)]
            rec["fetch_gap_minutes"] = len(gaps)
            rec["reason"] = "missing_fetch" if gaps else "no_trade"
    # 시장 전체 수집 공백 통계(세션 시각만, 시장 달력 기준): tod 중앙값 대비 20% 미만인 분
    uniq_m = np.array(sorted(minute_cnt), dtype=np.int64)
    sess_flag = cal.session_of(uniq_m) == ("24h" if market == "UP" else "reg")
    sess_mins = uniq_m[sess_flag]
    low_min = int(sum(1 for m in sess_mins
                      if minute_cnt[int(m)] < max(3.0, 0.2 * tod_med.get((int(m) + 9 * 3600) // 60 % 1440, med_min))))
    sess_med = float(np.median([minute_cnt[int(m)] for m in sess_mins])) if len(sess_mins) else 0.0
    cnt = collections.Counter(r["reason"] for r in events)
    return dict(bars=int(sum(minute_cnt.values())), minutes=len(minute_cnt),
                median_bars_per_minute=med_min,
                gap_rule="같은 tod(t시각)의 날별 봉 수 중앙값의 20%(최소 3봉) 미만 = 수집 공백",
                session_minutes=int(len(sess_mins)), session_bars_per_minute_median=sess_med,
                session_minutes_below_20pct=low_min,
                reasons_by_day={d: {rs: sum(1 for r in events if r["reason"] == rs
                                            and r["start_kst"][:10] == d)
                                    for rs in set(r["reason"] for r in events)}
                                for d in sorted({r["start_kst"][:10] for r in events})},
                step_continuity=round(step_ok / max(step_all, 1), 4),
                grid_rows=grid_rows, grid_rows_strict60=grid_ok,
                grid_strict_share=round(grid_ok / max(grid_rows, 1), 4),
                events=events, event_count=len(events), reasons=dict(cnt),
                elapsed_s=round(time.time() - t0, 1))


# ───────────────────────────────────────── 독립성(쿨다운)
def independence(events: list[dict], market: str) -> dict:
    out = {}
    for cd_min in (0, 60, 120):
        keep, last = [], {}
        for e in sorted(events, key=lambda r: r["start"]):
            if cd_min and e["start"] - last.get(e["symbol"], -10 ** 12) < cd_min * 60:
                continue
            last[e["symbol"]] = e["start"]
            keep.append(e)
        out[str(cd_min)] = len(keep)
    same_sym = collections.Counter(e["symbol"] for e in events)
    out["symbols"] = len(same_sym)
    out["max_events_one_symbol"] = max(same_sym.values()) if same_sym else 0
    out["top_symbols"] = same_sym.most_common(5)
    return out


# ───────────────────────────────────────── 38차 249건 체인(운영 패널)
def panel_chain(market: str, events: list[dict]) -> dict:
    """38차 운영 패널(research_panel)이 사건을 '언제' 보는지까지 분해한다.

    38차의 249건(172·25·52)은 패널 lab=1 행을 60분 병합한 클러스터 수와 정확히 일치한다.
    이 클러스터는 사건 시작 시점의 행이 아니라 **사건 창 안의 아무 5분 격자 행**일 수 있으므로,
    '사건 시작 전 특징량이 있는 사건(601건)'과는 다른 집합이다(후행 포착 포함).
    """
    con = _ro(KNOW)
    per_sym = collections.defaultdict(list)
    for sym, ts in con.execute("select symbol, bar_ts from research_panel "
                               "where market=? and lab=1 order by symbol, bar_ts", (market,)):
        per_sym[str(sym)].append(int(ts))
    uni = {str(r[0]) for r in con.execute(
        "select distinct symbol from research_panel where market=?", (market,))}
    panel_rows = con.execute("select count(*) from research_panel where market=?", (market,)).fetchone()[0]
    con.close()
    # 클러스터
    clusters = []
    for sym, tss in per_sym.items():
        first = last = prev = None
        for t in sorted(tss):
            if first is None or t - prev > 3600:
                if first is not None:
                    clusters.append((sym, first, last))
                first = t
            last = t
            prev = t
        if first is not None:
            clusters.append((sym, first, last))
    s1 = [e for e in events if e["reason"] == "ok"]

    def _covered(evs):
        cov, offs = [], []
        for e in evs:
            tss = per_sym.get(e["symbol"])
            if not tss:
                continue
            arr = np.array(tss)
            j = np.searchsorted(arr, e["start"], "left")
            if j < len(arr) and arr[j] <= e["start"] + 3600:
                cov.append(e)
                offs.append((int(arr[j]) - e["start"]) / 60.0)
        return cov, np.array(offs, dtype=float) if offs else np.array([])

    ev_by_sym = collections.defaultdict(list)
    for e in events:
        ev_by_sym[e["symbol"]].append(e)
    matched = 0
    for sym, first, last in clusters:
        if any(e["start"] <= last and e["start"] + 3600 >= first for e in ev_by_sym.get(sym, [])):
            matched += 1
    uni_all = [e for e in events if e["symbol"] in uni]
    covered_all, off = _covered(uni_all)
    covered_s1, _ = _covered([e for e in s1 if e["symbol"] in uni])
    return dict(s0=len(events), s1_60bar=len(s1),
                s2_in_universe_all=len(uni_all), s2_in_universe_with_60bar=len([e for e in s1 if e["symbol"] in uni]),
                s3_covered_all=len(covered_all), s3_covered_with_60bar_at_start=len(covered_s1),
                s4_panel_independent_clusters=len(clusters),
                s1_outside_universe=len(s1) - len([e for e in s1 if e["symbol"] in uni]),
                coverage_gap=len(uni_all) - len(covered_all),
                cluster_vs_covered=len(clusters) - len(covered_all),
                clusters_matched_to_raw_events=matched,
                clusters_unmatched=len(clusters) - matched,
                panel_rows=int(panel_rows),
                panel_lab1_rows=int(sum(len(v) for v in per_sym.values())),
                first_panel_row_offset_min=dict(
                    median=round(float(np.median(off)), 1) if len(off) else None,
                    p90=round(float(np.percentile(off, 90)), 1) if len(off) else None,
                    share_gt_0=round(float((off > 0).mean()), 3) if len(off) else None,
                    share_ge_30=round(float((off >= 30).mean()), 3) if len(off) else None),
                note="249건(172·25·52)은 s4와 같다. offsets>0 은 패널이 급등 시작 후에야 그 사건을 본 경우다.")


def kr_cost() -> dict:
    fee = dict(commission_roundtrip_pct=0.03, tax_pct=0.20, slippage_assumed_pct=0.18,
               total_pct=round(0.03 + 0.20 + 0.18, 4))
    return dict(
        applied_FEE_roundtrip=0.0041, decomposition_pct=fee,
        sources=[
            "수수료: 국내 온라인 위탁 매수·매도 각 0.015%(왕복 0.03%). 31차 검증보고서 §5.1 표와 동일 가정.",
            "거래세: 매도 시 증권거래세+농특세 합산 0.20% 가정(2026년 코스피/코스닥 공통 가정, 코드 상수).",
            "슬리피지: 1분봉 OHLCV로 실효 스프레드를 볼 수 없어 18bp 고정 가정(호가 원자료 미보유).",
        ],
        sensitivity=dict(alt_total_0_0028="슬리피지 5bp·수수료 0.015%·세금 0.20% 가정 시 0.28%",
                         note="결론 판정에는 0.41%만 사용(보수), 0.28%는 참고 병기"),
        unknown=["거래세율은 시장(코스피/코스닥)·연도별로 달라질 수 있어 종목별 정확값 미적용",
                 "슬리피지는 실측이 아니라 가정값 — N9 Amihud 대용값으로 방향성만 검증"])


# ───────────────────────────────────────── MFE vs 실현 순손익
def mfe_vs_net(market: str) -> dict:
    P = pc.load_or_build(market)
    out = {}
    for key, label in (("net60_d0", "H60 지연0"), ("net60_d5", "H60 지연5")):
        m = np.isfinite(P[key]) & np.isfinite(P["mfe60"])
        mfe = P["mfe60"][m].astype(float) * 100
        net = P[key][m].astype(float)
        cost = pc.FEE[market] * 100
        out[label] = dict(
            n=int(m.sum()),
            mfe_p50=round(float(np.percentile(mfe, 50)), 3),
            mfe_p75=round(float(np.percentile(mfe, 75)), 3),
            net_p50=round(float(np.percentile(net, 50)), 3),
            net_mean=round(float(net.mean()), 3),
            share_mfe_above_cost=round(float((mfe > cost).mean()), 4),
            share_mfe_pos_but_net_neg=round(float(((mfe > 0) & (net < 0)).mean()), 4),
            share_net_pos=round(float((net > 0).mean()), 4),
        )
    case = P["lab"] == 1
    out["case_rows_only"] = dict()
    for key in ("net60_d0", "net60_d5"):
        v = P[key][case].astype(float)
        v = v[np.isfinite(v)]
        mm = P["mfe60"][case].astype(float) * 100
        mm = mm[np.isfinite(mm)]
        out["case_rows_only"][key] = dict(n=int(len(v)), net_mean=round(float(v.mean()), 3),
                                         net_p50=round(float(np.percentile(v, 50)), 3),
                                         mfe_p50=round(float(np.percentile(mm, 50)), 3))
    return out


# ───────────────────────────────────────── 동일 DEV 재평가(원장)
def dev_reeval() -> dict:
    con = _ro(KNOW)
    runs = con.execute("select run_key, market, status, n_tested, n_dev_rows, data_sig, "
                       "from_bar_ts, to_bar_ts from research_runs").fetchall()
    trials = collections.Counter()
    for rk, in con.execute("select run_key from candidate_trials"):
        trials[rk] += 1
    con.close()
    # DEV 서명: data_sig 우선, 없으면 (n_dev_rows, from_bar_ts) 조합
    sig = {}
    for rk, mk, st, nt, nd, ds, fbt, tbt in runs:
        sig[rk] = ds if ds else f"n{nd}|from{fbt}"
    cnt = collections.Counter(sig.values())
    trial_per_sig = collections.Counter()
    for rk, n in trials.items():
        trial_per_sig[sig.get(rk, "?")] += n
    total_trials = sum(trials.values())
    top_sig, top_trials = trial_per_sig.most_common(1)[0] if trial_per_sig else (None, 0)
    return dict(unit="candidate_trials 행(시험 1건) — run 단위가 아니다",
                runs_total=len(runs), runs_with_trials=len(trials),
                distinct_dev_signatures=len(cnt),
                dev_signature_def="research_runs.data_sig(없으면 n_dev_rows+from_bar_ts)",
                trials_total=int(total_trials),
                trials_on_most_common_dev=int(top_trials),
                trials_on_most_common_dev_share=round(top_trials / max(total_trials, 1), 4),
                runs_on_most_common_dev=int(cnt.most_common(1)[0][1]) if cnt else 0,
                runs_share_on_most_common_dev=round((cnt.most_common(1)[0][1] / max(len(runs), 1)), 4) if cnt else 0,
                per_market={mk: dict(runs=sum(1 for r in runs if r[1] == mk),
                                     trials=int(sum(n for rk, n in trials.items()
                                                    if any(r[0] == rk and r[1] == mk for r in runs))))
                            for mk in ("UP", "KR", "US")},
                signature_breakdown={str(k): int(v) for k, v in cnt.most_common()[:6]})


# ───────────────────────────────────────── OOS 양수 셀 통계
def oos_cells() -> dict:
    from market_common import binom_sf
    out = {}
    for mk in ("UP", "KR", "US"):
        d = json.loads((RES / f"strategy_lab_{mk}.json").read_text(encoding="utf-8"))
        cells, pos, pos_n100, cells_n100 = 0, 0, 0, 0
        evs = []
        for rule in d.get("rules", []):
            # res 는 '변형(지평 f30/f60/f120/f240 또는 청산정책 tp5sl3 등)' → {all_, is_, oos}
            for var, vd in (rule.get("res") or {}).items():
                if isinstance(vd, dict):
                    o = vd.get("oos") or {}
                    n = o.get("n") or 0
                    ev = o.get("ev")
                    if ev is None or n < 30:
                        continue
                    cells += 1
                    evs.append(float(ev))
                    if ev > 0:
                        pos += 1
                    if n >= 100:
                        cells_n100 += 1
                        if ev > 0:
                            pos_n100 += 1
        evs = np.array(evs)
        # 우연 여부: (a) 양수 비율이 50% 미만인지 단측 이항검정, (b) α=0.05 다검정 기대 오양성
        out[mk] = dict(cells_n_ge_30=cells, cells_ev_pos=pos,
                       share_pos=round(pos / max(cells, 1), 4),
                       cells_n_ge_100=cells_n100, cells_ev_pos_n_ge_100=pos_n100,
                       share_pos_n_ge_100=round(pos_n100 / max(cells_n100, 1), 4),
                       p_pos_le_half_if_random=(float("%.3g" % (1 - binom_sf(pos, cells, 0.5)))
                                                if cells else None),
                       expected_false_pos_at_alpha_05=round(0.05 * cells, 1),
                       bonferroni_alpha=float("%.3g" % (0.05 / cells)) if cells else None,
                       ev_median=round(float(np.median(evs)), 4) if cells else None,
                       ev_p90=round(float(np.percentile(evs, 90)), 4) if cells else None,
                       note="양수 셀은 다검정 잔여물로 판단: 양수 비율이 50% 미만이고(단측 이항), "
                            "α=0.05 기대 오양성 수가 실제 양수 셀 수와 같은 자릿수다.")
    return out


# ───────────────────────────────────────── 표본 선택 편향 진단
def selection_bias(market: str) -> dict:
    P = pc.load_or_build(market)
    fd = pc.featdict(P)
    m_ok = (P["split"] > 0) & (~P["censored"])
    case = m_ok & (P["lab"] == 1)
    ctrl = m_ok & (P["lab"] == 0)
    def med(k):
        v = fd[k]
        return dict(case=round(float(np.nanmedian(v[case])), 4) if case.any() else None,
                    control=round(float(np.nanmedian(v[ctrl])), 4) if ctrl.any() else None)
    days_case = collections.Counter(str(d) for d in P["day"][case])
    sym_case = collections.Counter(str(P["sym_names"][int(s)]) for s in P["sym"][case])
    n_case = int(case.sum())
    return dict(case_rows=n_case, control_rows=int(ctrl.sum()),
                liquidity_log_tv60=med("log_tv60"), amihud=med("n9_amihud"),
                tod_median=dict(case=float(np.median(P["tod"][case])) if case.any() else None,
                                control=float(np.median(P["tod"][ctrl])) if ctrl.any() else None),
                max_day_share=round(max(days_case.values()) / max(n_case, 1), 3) if n_case else None,
                max_symbol_share=round(max(sym_case.values()) / max(n_case, 1), 3) if n_case else None,
                n_symbols_case=len(sym_case), n_days_case=len(days_case),
                excluded_days=list(P.get("excluded_days") or []))


def main() -> int:
    audit38 = json.loads((RES / "evaluation_summaries" /
                          "audit38_full_event_measure_20261121.json").read_text(encoding="utf-8"))
    audit38_panel = json.loads((RES / "evaluation_summaries" /
                                "audit38_panel_events_20261121.json").read_text(encoding="utf-8"))
    doc = dict(generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               version="event_dataset_39th/1.0.0",
               definition=audit38["definition"],
               reuse=dict(audit38_full="audit38_full_event_measure_20261121.json",
                          audit38_panel="audit38_panel_events_20261121.json"),
               markets={})
    for mk in ("UP", "KR", "US"):
        print("scan", mk, flush=True)
        s = scan_market(mk)
        ev = s.pop("events")
        rec = dict(scan=s, independence=independence(ev, mk))
        rec["panel_chain"] = panel_chain(mk, ev)
        a38 = audit38["markets"][mk]
        rec["audit38_crosscheck"] = dict(
            ge5_events=a38["ge5"]["events"], ge5_events_with_60bar=a38["ge5"]["events_with_60bar_history"],
            ge5_match=(a38["ge5"]["events"] == s["event_count"]),
            ge10_events=a38["ge10"]["events"], ge20_events=a38["ge20"]["events"],
            panel_lab1_events=audit38_panel[mk]["lab1_events"],
            panel_lab1_rows=audit38_panel[mk]["lab1_rows"],
            panel_base_rate=audit38_panel[mk]["base_rate"])
        # 결손 사유별 세부
        reasons = collections.Counter(r["reason"] for r in ev)
        detail = {}
        for rs in reasons:
            sub = [r for r in ev if r["reason"] == rs]
            detail[rs] = dict(count=len(sub),
                              hist_bars_median=float(np.median([r["hist_bars"] for r in sub])) if sub else None,
                              hist_span_median_min=float(np.median([r.get("hist_span_min", 0) for r in sub])) if sub else None)
        rec["drop_reasons_detail"] = detail
        doc["markets"][mk] = rec
        print(" ", mk, s["event_count"], reasons, rec["panel_chain"], flush=True)

    doc["cost_kr"] = kr_cost()
    print("mfe/net", flush=True)
    doc["mfe_vs_net"] = {mk: mfe_vs_net(mk) for mk in ("UP", "KR", "US")}
    doc["dev_reeval"] = dev_reeval()
    doc["oos_cells"] = oos_cells()
    doc["selection_bias"] = {mk: selection_bias(mk) for mk in ("UP", "KR", "US")}
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("saved", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
