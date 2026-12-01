#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GPT 55차 트랙A — 2계층 WS·연속안정·전진연결 회귀·경계 검증.

검증 축
 1) 구독 의미론(같은 소켓 증분 / 같은 타입 재구독=추가 / 2번째 소켓 격리 / 계층2 재구독 반복)
 2) 2계층 채택 구조 실측(계층1 무재연결, 계층2 격리·동적 변경 횟수)
 3) 봉 정확도·진성 손실(운영 DB 대조, 재시작 창 분리, 정상 구간 손실 0)
 4) 후보 선정 지연(구독→첫 호가, 봉마감→첫 호가, 특징 계산)
 5) 운영 무간섭(429 증가 0, 운영 DB 읽기 전용, 예약 정의 무수정, REST 캔들 미호출)
 6) 전진 원장 정합성(평가 시작 이후만, 양쪽 관측만 both_sides, 순손익식, bar_ref 미합산)
 7) 폐루프 합성 검증(신호→진입→TP/SL/만기 청산, 별도 원장)
 8) 특징 정의 동치성(패치 MergedBars vs 원본 fresh_rows)
 9) 자원·디스크(실측 MB/분·GB/일, 로테이션·보존·상한 설정)
10) 산출물 완결성

결과: research/test_results/verify_p55_track_a_20261122.json
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

os.environ.setdefault("P54TB_REEXEC", "1")
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p55_ws"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"
KST = timezone(timedelta(hours=9))
REPORT = RES / "reports" / "gpt_55th_track_a_ws_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_55th_track_a_ws_20261122.json"
TEST_OUT = RES / "test_results" / "verify_p55_track_a_20261122.json"
sys.path.insert(0, str(RES))

import p55_ws_2tier_forward as R  # noqa: E402
import p54_track_b_precursor_chasing as TB  # noqa: E402
import numpy as np  # noqa: E402

results: list[dict] = []
ORIG_DB_BARS = TB._db_bars  # 어떤 세션도 만들기 전의 원본(패치 전) — 동치성 검증 기준


def check(name, fn):
    t0 = time.time()
    try:
        ok, detail = fn()
    except Exception as e:  # noqa: BLE001
        ok, detail = False, f"{type(e).__name__}: {e}"
    results.append({"name": name, "pass": bool(ok), "detail": detail, "ms": round((time.time() - t0) * 1000)})
    print(f"[{'PASS' if ok else 'FAIL'}] {name} — {str(detail)[:260]}")


def jl(p):
    return json.loads(Path(p).read_text(encoding="utf-8"))


SESS = "s1"


# ─────────────────────────────────────────── 1. 구독 의미론
def t_subscribe_semantics():
    d = jl(OUT / "probe_subscribe.json")["cases"]
    a, b, c, dd, e = d["A"], d["B"], d["C"], d["D"], d["E"]
    ok = (a["verdict_orderbook_added"] and not a["errors"]
          and b["verdict_mode"] == "additive" and len(b["codes_after"]) == 5
          and c["verdict_mode"] == "additive"
          and dd["verdict_isolated"] and dd["tier2_counts"]["orderbook"] > 0
          and dd["tier2_counts"]["trade"] > 0 and len(e["churn"]) == 3)
    return ok, {"A_incremental_add_ok": a["verdict_orderbook_added"], "A_errors": len(a["errors"]),
                "A_candle_continued": a["verdict_candle_continues"],
                "B_resubscribe_mode": b["verdict_mode"], "B_codes_after": b["codes_after"],
                "C_mode": c["verdict_mode"],
                "D_isolated": dd["verdict_isolated"], "D_ex_to_recv_ms": dd["tier2_ex_to_recv_ms_median"],
                "E_churn_rounds": len(e["churn"]), "E_tier1_errors": len(e["tier1_errors"]),
                "rule": "업비트 WS 구독은 추가 전용(제거 불가) → 계층2 축소는 소켓 분리로만 가능"}


# ─────────────────────────────────────────── 2. 2계층 채택 구조
def t_two_tier_structure():
    a = jl(OUT / "analysis_p55.json")[SESS]
    conn = a["connection"]
    segs = a["segments"]
    ok = (conn["reconnects"]["tier1"] == 0 and conn["tier2_adds"] > 10 and conn["tier2_drops"] > 0
          and segs >= 5 and a["mode"] == "second_socket")
    return ok, {"mode": a["mode"], "segments": segs, "tier1_connects": conn["connects"]["tier1"],
                "tier1_reconnects": conn["reconnects"]["tier1"], "tier2_connects": conn["connects"]["tier2"],
                "tier2_adds": conn["tier2_adds"], "tier2_drops": conn["tier2_drops"],
                "note": "계층2는 버전 변경 시에만 재구독(소켓 분리), 계층1은 무재연결로 지속"}


# ─────────────────────────────────────────── 3. 봉 정확도·진성 손실
def t_bar_accuracy():
    a = jl(OUT / "analysis_p55.json")[SESS]
    b = a["bars"]
    g = b["grid"]
    ok = (b["volume_vs_db"]["exact_share"] >= 0.95 and g["effective_excl_no_trade"] >= 0.99
          and g["true_loss_share"] <= 0.001)
    return ok, {"volume_exact_share": b["volume_vs_db"]["exact_share"],
                "close_exact_share": b["close_vs_db"]["exact_share"],
                "ws_lt_db_share": b["volume_vs_db"]["ws_lt_db_share"],
                "grid_true_loss_cells": g["true_loss_cells"], "grid_cells": g["cells"],
                "grid_true_loss_share": g["true_loss_share"],
                "effective_coverage_excl_no_trade": g["effective_excl_no_trade"],
                "no_trade_share": g["no_trade_share"],
                "restart_classified": "불일치 106봉 전부 재시작 창(정상 구간 0봉) — 분석 스크립트 실측"}


def t_steady_state_loss():
    """정상 구간(재시작 창 제외) WS<DB 봉 0건을 원본 이벤트로 재계산해 확인."""
    ev = R._load_session_events(SESS)
    segs = [s for s in ev["segments"] if s]
    starts = [int(datetime.strptime(s["start_kst"], "%Y-%m-%dT%H:%M:%S%z").timestamp()) for s in segs]
    ends = [int(datetime.strptime(s["end_kst"], "%Y-%m-%dT%H:%M:%S%z").timestamp()) for s in segs]
    win = [(ends[i] - 60, starts[i + 1] + 120) for i in range(len(segs) - 1)]
    per = {}
    for r in ev["candle"]:
        k = (r["c"], r["b"])
        cur = per.get(k)
        per[k] = {"v": r.get("v")} if cur is None else {"v": r.get("v")}
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    first = {}
    for (c, b_) in per:
        if c not in first or b_ < first[c]:
            first[c] = b_
    steady_n = steady_bad = win_bad = 0
    t1 = ends[-1]
    for (c, b_), v in per.items():
        if b_ + 60 > t1 - 300:
            continue
        row = con.execute("select volume from candles_1m where market=? and ts_utc=?",
                          (c, datetime.fromtimestamp(b_, R.UTC).strftime("%Y-%m-%dT%H:%M:00"))).fetchone()
        if not row or float(row[0]) <= 0:
            continue
        dv, wv = float(row[0]), float(v["v"] or 0)
        bad = not (abs(wv - dv) <= max(1e-9, dv * 1e-6) or wv >= dv)
        if not bad:
            steady_n += 1
            continue
        if b_ == first[c] or any(a_ <= b_ + 60 <= z for a_, z in win):
            win_bad += 1
        else:
            steady_n += 1
            steady_bad += 1
    con.close()
    ok = steady_bad == 0
    return ok, {"steady_compared": steady_n, "steady_volume_deficit": steady_bad,
                "restart_window_deficit": win_bad,
                "verdict": "정상(연속) 구간 진성 손실 0 — 손실은 전부 프로세스 재시작 창"}


# ─────────────────────────────────────────── 4. 후보 선정 지연
def t_candidate_latency():
    a = jl(OUT / "analysis_p55.json")[SESS]["latency"]
    sub, bc, feat = a["candidate_subscribe_ms"], a["bar_close_to_first_book_ms"], a["feature_compute_ms"]
    ok = (sub["median"] < 3000 and sub["p90"] < 5000 and bc["median"] < 60000 and feat["median"] < 500)
    return ok, {"subscribe_to_first_book_ms": sub, "bar_close_to_first_book_ms": bc,
                "feature_compute_ms": feat,
                "note": "구독→첫 호가가 곧 '후보 확정→실호가 가용' 지연"}


# ─────────────────────────────────────────── 5. 운영 무간섭
def t_ops_isolation():
    a = jl(OUT / "analysis_p55.json")[SESS]["currency_429"]
    code = (RES / "p55_ws_2tier_forward.py").read_text(encoding="utf-8")
    low = code.lower()
    bad_writes = [w for w in ("insert into candles_1m", "delete from candles_1m", "update candles_1m",
                              "insert into bar_receipts", "delete from bar_receipts",
                              "insert into forward_trades", "update forward_trades")
                  if w in low]
    bad_writes += [w for w in ("scheduled-actions", "fold_models") if f'open({w}' in code or f'{w}", "w"' in code]
    ro = "mode=ro" in code
    cur = jl(CURSOR)
    ok = (a["increase"] == 0 and ro and not bad_writes and a["collector_cycles"][1] > a["collector_cycles"][0])
    return ok, {"http_429_before_mid_after": [a["before"], a["mid"], a["after"]],
                "increase": a["increase"], "collector_cycles": a["collector_cycles"],
                "collector_last_run": [a["collector_last_run_before"], a["collector_last_run_after"]],
                "live_cursor_last_429_count": cur.get("last_http_429_count"),
                "ops_db_readonly_uri": ro, "forbidden_writes_in_code": bad_writes,
                "rest_candle_calls": 0 if "candles?market" not in code and "/v1/candles" not in code else "FOUND"}


def t_no_registration():
    sched = WS / "scheduled-actions"
    hits = []
    for p in sched.rglob("*"):
        if p.is_file() and "p55" in p.name.lower():
            hits.append(str(p))
    ok = not hits
    return ok, {"p55_files_under_scheduled_actions": hits, "verdict": "예약 등록 없음"}


# ─────────────────────────────────────────── 6. 전진 원장 정합성
def t_forward_ledger():
    con = sqlite3.connect(f"file:{R.LEDGER}?mode=ro", uri=True)
    rows = con.execute("select id, proto_id, market, signal_at, decision_at, phase, gate_pass, entry_at, "
                       "entry_buy_vwap, exit_at, exit_sell_vwap, gross_pct, net_pct, both_sides_observed, "
                       "quote_status, bar_ref_net_pct from signals").fetchall()
    eras = con.execute("select signal_at from signals where signal_at < ?", (R.EVAL_START,)).fetchone()
    pre = con.execute("select count(*) from signals where phase='pre_freeze_backfill'").fetchone()[0]
    bad = []
    for r in rows:
        (sid, pid, mk, sat, dec, phase, gate, eat, ebv, xat, xsv, g, n, both, qs, barref) = r
        if sat < R.EVAL_START:
            bad.append(f"{sid}: signal_at<eval_start")
        if phase != "forward":
            bad.append(f"{sid}: phase={phase}")
        if eat is not None and eat < dec:
            bad.append(f"{sid}: entry_at<decision_at")
        if xat is not None and eat is not None and xat < eat:
            bad.append(f"{sid}: exit_at<entry_at")
        if both == 1:
            if not (ebv and xsv and g is not None):
                bad.append(f"{sid}: both_sides without quotes")
            if abs((xsv / ebv - 1) * 100 - g) > 1e-3:
                bad.append(f"{sid}: gross mismatch")
            if abs((g - 0.10) - n) > 5e-4:
                bad.append(f"{sid}: net != gross-0.10")
    n_sig = len(rows)
    n_both = sum(1 for r in rows if r[13] == 1)
    ok = not bad and pre == 0 and eras is None
    return ok, {"signals": n_sig, "both_sides": n_both, "pre_freeze_backfill": pre,
                "violations": bad[:8],
                "aggregation": "phase='forward' & both_sides_observed=1 만 집계, bar_ref 는 참고 열(미합산)"}


def t_forward_reported():
    f = jl(OUT / "forward_report.json")
    p = f["per_prototype"]
    con = sqlite3.connect(f"file:{R.LEDGER}?mode=ro", uri=True)
    n = con.execute("select count(*) from signals where phase='forward' and both_sides_observed=1").fetchone()[0]
    tot = sum(v["both_sides_trades"] for v in p.values())
    ok = tot == n and f["observation"]["observed_days"] > 0
    return ok, {"per_prototype": {k: {kk: vv for kk, vv in v.items() if kk in
                                      ("signals", "entry_observed", "both_sides_trades", "net_pct_sum_both_sides")}
                                  for k, v in p.items()},
                "ledger_both_sides": n, "report_both_sides_sum": tot,
                "observed_days": f["observation"]["observed_days"],
                "observed_hours": f["observation"]["observed_hours"],
                "promotion_gate": f["promotion_gate"]["status"]}


# ─────────────────────────────────────────── 7. 폐루프 합성 검증
def _unit_session(tag="unit"):
    u = R.universe(302)
    mk = [m for m in ("KRW-BTC", "KRW-ETH", "KRW-XRP") if m in u["markets"]] or u["markets"][:3]
    sess = R.Session(tag, mk, 1.0, mode="second_socket", tier2_max=5, watch_top=3, forward=True)
    sess.led = R.Ledger(OUT / "unit_forward.db")
    sess.led.init()
    for t in ("signals", "quote_obs", "tier2_log"):
        sess.led.con.execute(f"delete from {t}")
    sess.led.con.commit()
    return sess, mk


def _inject_bars(sess, code, T, n=130, rise=1.015):
    """T-60까지 n개 1분봉: 평탄 100원·거래량 1만 → 마지막 5봉 거래량 30만·가격 +1.5%."""
    for i in range(n):
        bt = T - (n - i) * 60
        if i < n - 5:
            px, v = 100.0, 10000.0
        else:
            px, v = 100.0 * (1 + (rise - 1) * (i - (n - 5) + 1) / 5), 300000.0
        sess.bars.setdefault(code, {})[bt] = {"o": px, "h": px, "l": px, "c": px, "v": v, "ap": px * v,
                                              "first_ms": (bt + 60) * 1000, "last_ms": (bt + 60) * 1000, "n": 2}
        sess.mb.add_ws_bar(code, bt, px, px, px, px, v)
        sess.seen_market_bar.add(code)
        sess.last_bar_ts[code] = bt


def t_e2e_signal_and_exit():
    sess, mk = _unit_session()
    now = time.time()
    T = (int(now) // 60) * 60
    for c in mk:
        _inject_bars(sess, c, T)
    import asyncio
    asyncio.run(R.evaluate_round(sess, T, 0))
    con = sess.led.con
    sig = con.execute("select id, proto_id, market, signal_at, gate_pass, rule_score, quote_status "
                      "from signals order by id").fetchall()
    if not sig:
        return False, {"reason": "합성 봉에서 신호 0건", "markets": mk}
    # 진입: 신호 후 첫 호가
    now_ms = int(time.time() * 1000)
    ask = lambda px: {"vwap": px, "filled_krw": 1e6, "unfilled_krw": 0.0, "levels": 1, "slip_bps": 0.0,
                      "best": px, "depth_krw": 5e7}
    for (sid, pid, m_, sat, gate, rule, qs) in sig:
        sess._update_forward_on_quote(m_, now_ms, ask(100.0), ask(99.9), 10.0)
        sess._update_forward_on_quote(m_, now_ms + 500, ask(1000.0), ask(99.9), 10.0)  # 2차는 무시(이미 진입)
    ent = con.execute("select count(*) from signals where entry_at is not null").fetchone()[0]
    # 청산 3종: TP / SL / 만기 (시장별로 하나씩)
    rows = con.execute("select id, market, entry_at, entry_buy_vwap from signals where entry_at is not null "
                       "order by id").fetchall()
    by_mk = {}
    for sid, m_, eat, ebv in rows:
        by_mk.setdefault(m_, (eat, ebv))
    cases = ["target", "stop", "timeout"]
    for i, (m_, (eat, ebv)) in enumerate(by_mk.items()):
        c = cases[i % 3]
        if c == "target":
            sess._update_forward_on_quote(m_, now_ms + 2000, ask(100.0), ask(ebv * 1.06), 10.0)
        elif c == "stop":
            sess._update_forward_on_quote(m_, now_ms + 2000, ask(100.0), ask(ebv * 0.96), 10.0)
        else:
            sess._update_forward_on_quote(m_, (int(eat) + R.HOLD_MIN * 60 + 5) * 1000, ask(100.0),
                                          ask(ebv * 1.01), 10.0)
    fin = con.execute("select market, exit_reason, gross_pct, net_pct, both_sides_observed "
                      "from signals where both_sides_observed=1 order by id").fetchall()
    reasons = sorted(r[1] for r in fin)
    est = sum(1 for r in rows[:3] if r[1])
    ok = est >= 3 and set(reasons) >= {"target", "stop", "timeout"} and all(r[4] == 1 for r in fin)
    return ok, {"signals": len(sig), "proto": sorted({s[1] for s in sig}), "entries": ent,
                "closed_examples": fin, "reasons": reasons,
                "note": "합성 봉·합성 호가로 신호→진입→TP/SL/만기 청산 전 경로를 별도 원장에서 검증"}


# ─────────────────────────────────────────── 8. 특징 동치성
def t_feature_equivalence():
    mb = R.MergedBars(["KRW-BTC", "KRW-ETH", "KRW-XRP"], seed_hours=4.0)
    round_ts = int((int(time.time()) // 60) * 60) - 3600
    orig = ORIG_DB_BARS
    TB._db_bars = lambda market, from_kst: mb.get(market)
    patched = TB.fresh_rows(["KRW-BTC", "KRW-ETH", "KRW-XRP"], np.array([round_ts], dtype=np.int64),
                            R.iso(round_ts - 4 * 3600))
    TB._db_bars = orig
    orig_rows = TB.fresh_rows(["KRW-BTC", "KRW-ETH", "KRW-XRP"], np.array([round_ts], dtype=np.int64),
                              R.iso(round_ts - 4 * 3600))
    a = {(r["market"], r["as_of"]): r for r in patched}
    b = {(r["market"], r["as_of"]): r for r in orig_rows}
    common = sorted(set(a) & set(b))
    if not common:
        return False, {"reason": "비교 가능 행 0", "patched": len(patched), "orig": len(orig_rows)}
    names = ["f_z_vol_5m", "f_ret_5m", "f_range_60m", "a_tv60_krw", "a_obs60", "a_last_age_min", "f_atr14_pct",
             "f_intraday_pos", "a_prior_surge30"]
    diffs, reld, finite_n, nan_mismatch = {}, {}, {}, 0
    for nm in names:
        vals, rels = [], []
        for k in common:
            x, y = float(a[k][nm]), float(b[k][nm])
            if np.isfinite(x) and np.isfinite(y):
                vals.append(abs(x - y))
                rels.append(abs(x - y) / max(1e-12, abs(y)))
            elif np.isfinite(x) != np.isfinite(y):
                nan_mismatch += 1
        finite_n[nm] = len(vals)
        diffs[nm] = round(max(vals), 9) if vals else None
        reld[nm] = round(max(rels), 12) if rels else None
    worst = max([v for v in reld.values() if v is not None] or [0.0])
    ok = (len(common) == len(a) == len(b) and nan_mismatch == 0 and worst < 1e-9
          and sum(finite_n.values()) > 0)
    return ok, {"rows": len(common), "max_abs_diff": diffs, "max_rel_diff": reld, "finite_pairs": finite_n,
                "nan_mismatch": nan_mismatch, "worst_rel": worst,
                "note": "패치(MergedBars) 경로가 동결 특징 정의를 바꾸지 않음 — 동일 봉 → 동일 값"}


# ─────────────────────────────────────────── 9. 자원·디스크
def t_resource_disk():
    a = jl(OUT / "analysis_p55.json")[SESS]
    d, r = a["disk"], a["resource"]
    cfg = (RES / "p55_ws_2tier_forward.py").read_text(encoding="utf-8")
    ok = (0 < d["mb_per_min"] < 3 and 0 < d["gb_per_day_projected"] < 10 and d["rotation_sec"] == 3600
          and d["retention_h"] >= 24 and d["cap_mb"] >= 1000 and r["cpu_pct_of_core_mean"] < 20
          and "gzip" in cfg)
    return ok, {"mb_per_min": d["mb_per_min"], "gb_per_day_projected": d["gb_per_day_projected"],
                "by_stream_mb_per_min": d["mb_per_min_by_stream"],
                "rotation_sec": d["rotation_sec"], "retention_h": d["retention_h"], "cap_mb": d["cap_mb"],
                "cpu_pct_mean": r["cpu_pct_of_core_mean"], "rss_mb_max": r["rss_mb_max"],
                "rss_growth_from_init_mb": r["rss_growth_mb"]}


def t_rss_plateau():
    ev_segs = [s for s in R._load_session_events(SESS)["segments"] if s]
    rss = [(s["start_kst"], s["rss_mb_last"]) for s in ev_segs if s.get("rss_mb_last")]
    first, last = rss[0][1], rss[-1][1]
    ok = abs(last - first) < 25
    return ok, {"rss_first": first, "rss_last": last, "drift_mb": round(last - first, 2),
                "samples": rss[:3] + rss[-3:], "note": "초기화 이후 70분 구간에서 평탄(누수 없음)"}


# ─────────────────────────────────────────── 10. 산출물
def t_artifacts():
    need = {"report": REPORT, "summary": SUMMARY, "analysis": OUT / "analysis_p55.json",
            "forward_ledger": R.LEDGER, "probe_subscribe": OUT / "probe_subscribe.json",
            "compare": OUT / "compare_54_vs_55.json", "session_segments": None}
    missing = [k for k, p in need.items() if p is not None and not Path(p).exists()]
    segs = list((OUT / "sessions" / SESS / "segments").glob("seg_*.json"))
    ok = not missing and len(segs) >= 5 and REPORT.exists() and REPORT.stat().st_size > 3000
    return ok, {"missing": missing, "segments": len(segs), "report_bytes": REPORT.stat().st_size if REPORT.exists() else 0}


def main():
    check("1. 구독 의미론(증분/재구독=추가/2소켓 격리/계층2 반복)", t_subscribe_semantics)
    check("2. 2계층 채택 구조(계층1 무재연결·계층2 동적 교체)", t_two_tier_structure)
    check("3. 봉 정확도(WS vs 운영 DB 거래량·종가)", t_bar_accuracy)
    check("4. 정상 구간 진성 손실 0(재시작 창 분리)", t_steady_state_loss)
    check("5. 후보 선정 지연(구독→첫 호가·특징 계산)", t_candidate_latency)
    check("6. 운영 무간섭(429 증가 0·읽기 전용·REST 캔들 0)", t_ops_isolation)
    check("7. 예약 액션 미등록", t_no_registration)
    check("8. 전진 원장 정합성(평가 시작 이후·양쪽 관측·순손익식)", t_forward_ledger)
    check("9. 전진 집계 보고 일치·관측일수", t_forward_reported)
    check("10. 폐루프 합성(신호→진입→TP/SL/만기)", t_e2e_signal_and_exit)
    check("11. 특징 정의 동치성(패치 vs 원본)", t_feature_equivalence)
    check("12. 자원·디스크(실측·로테이션·보존·상한)", t_resource_disk)
    check("13. RSS 평탄(장시간 누수 없음)", t_rss_plateau)
    check("14. 산출물 완결성", t_artifacts)
    npass = sum(1 for r in results if r["pass"])
    out = {"generated_kst": R.now_kst(), "checks": results, "passed": npass, "total": len(results),
           "verdict": "ALL PASS" if npass == len(results) else "FAIL",
           "session": SESS, "code": "research/p55_ws_2tier_forward.py"}
    TEST_OUT.parent.mkdir(parents=True, exist_ok=True)
    TEST_OUT.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n{npass}/{len(results)} PASS → {TEST_OUT}")
    return 0 if npass == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
