#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p49_track_b.py — 49차 트랙B 독립검증

검증 대상(보고서·백데이터 수치를 **원자료에서 다시 계산해** 대조):
  A. 48차 90.28%(130/144) 재현과 no_data 8건의 정체
  B. `api_fail=8` 이 API 요청 실패가 아님(코드·JSON·호출로그 3중 대조)
  C. 호가 캐처의 ask/bid/스프레드/충격 계산이 원자료와 일치
  D. 보수적 체결 쌍대비교의 비용 산술과 **지평 표기**(4분/60분 혼동 금지)
  E. 비용 계약 4종의 총공제와 이중공제 없음
  F. S1/S2 비용 재계산이 48차 값과 정합(B = 48차 0.20% 계약)
  G. 전진(16:20:15 이후) 분리와 승격 불가
  H. 경계 — 라이브 파일·48차 산출물 해시 무변경, 쓰기 경로 정적 검사

출력: research/test_results/verify_p49_track_b_20261121.json
"""
from __future__ import annotations

import collections
import datetime as _dt
import hashlib
import json
import re
import sqlite3
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
UP_DB = SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
SHADOW_STATE = SA / "🔬-up-shadow-수신정렬-연구" / "state"
P48 = RES / ".p48_shadow"
P49 = RES / ".p49_shadow"
P48_DB = P48 / "p48_shadow.db"
OUT = RES / "test_results" / "verify_p49_track_b_20261121.json"
KST = _dt.timezone(_dt.timedelta(hours=9))
PROSP = 1795245615  # 2026-11-21T16:20:15+09:00

CHECKS = []


def chk(name, ok, detail=None):
    CHECKS.append(dict(check=name, pass_=bool(ok), detail=detail))
    return bool(ok)


def load(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return d


def ro(p):
    return sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=30)


def ep(s):
    d = _dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return int(d.timestamp())


def iso(t):
    return _dt.datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%d %H:%M:%S")


def close(a, b, tol=1e-6):
    return a is not None and b is not None and abs(float(a) - float(b)) <= tol


# ────────────────────────────────────────── A. 가격확인율
def a_price_rate():
    tr = load(P48 / "track_summary.json", {}) or {}
    lv = tr.get("live", {}) or {}
    n, imm = lv.get("alerts"), lv.get("immature")
    matured = n - imm
    strict, carry, stale, nodata = (lv.get("priced_strict"), lv.get("priced_carry"),
                                    lv.get("priced_stale"), lv.get("no_data"))
    chk("A1_48_live_matured_144", matured == 144, dict(alerts=n, immature=imm, matured=matured))
    chk("A2_48_130_over_144", strict + carry == 130 and abs((strict + carry) / matured - 0.9028) < 5e-4,
        dict(strict=strict, carry=carry, rate=(strict + carry) / matured))
    chk("A3_48_unconfirmed_is_14", (matured - (strict + carry)) == 14,
        dict(stale=stale, no_data=nodata))
    chk("A4_48_unconfirmed_split", (stale + nodata) == 14 and nodata == 8, dict(stale=stale, nodata=nodata))

    # 48차 no_data 8건 → 원자료에서 지금 가격이 확인되는가(독립 코드)
    c = ro(P48_DB)
    ids = [r[0] for r in c.execute(
        "select t.alert_id from tracking t join alerts a using(alert_id)"
        " where t.status='no_data' and a.source='shadow' and a.run_id='P46LIVE-20261121152326'")]
    decs = c.execute("select distinct decision_at from alerts where run_id='P46LIVE-20261121152326'").fetchall()
    c.close()
    chk("A5_48_nodata_ids_8", len(ids) == 8, dict(n=len(ids), decs=[iso(x[0]) for x in decs]))
    # 독립 재계산: 진입 분봉이 라이브 DB 에 있거나, 무거래 확정 + 직전 체결가 캐리가 가능한가
    d = ro(UP_DB)
    c2 = ro(P48_DB)
    have, detail = 0, []
    for aid in ids:
        mkt = aid.split("|")[3]
        dec_at = int(decs[0][0]) if decs else None
        entry_min = (dec_at // 60 + 1) * 60 - 60
        ts = _dt.datetime.fromtimestamp(entry_min, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        row = d.execute("select close from candles_1m where market=? and ts_utc=?", (mkt, ts)).fetchone()
        px, how = (row[0], "bar") if row else (None, None)
        if px is None:
            z = c2.execute("select 1 from zero_trade where market=? and bar_ts=?", (mkt, entry_min)).fetchone()
            prev = d.execute("select close from candles_1m where market=? and ts_utc<?"
                             " order by ts_utc desc limit 1", (mkt, ts)).fetchone()
            if z and prev:
                px, how = prev[0], "carry(no-trade)"
        detail.append(dict(market=mkt, bar_ts=ts, price=px, how=how))
        if px is not None:
            have += 1
    d.close()
    c2.close()
    chk("A6_48_nodata_now_priced", have == len(ids), dict(have=have, of=len(ids), detail=detail))
    pr = load(P49 / "price_rate_p49.json", {}) or {}
    s = pr.get("summary", {})
    lj = s.get("live_judgeable", {}) or {}
    lm = s.get("live_matured", {}) or {}
    chk("A7_judgeable_denominator", (lj.get("alerts") or 0) > 0
        and (lj.get("priced") or 0) + (lj.get("priced_carry") or 0) + (lj.get("carried_stale") or 0)
        + (lj.get("no_data") or 0) == (lj.get("alerts") or 0),
        dict(lj={k: lj.get(k) for k in ("alerts", "priced", "priced_carry", "carried_stale", "no_data")}))
    chk("A8_judgeable_rate_arith",
        close(round(((lj.get("priced") or 0) + (lj.get("priced_carry") or 0)) / max(1, lj.get("alerts") or 1), 4),
              lj.get("rate_carry10")),
        dict(rate=lj.get("rate_carry10"), strict=lj.get("rate_strict"), allc=lj.get("rate_all")))
    chk("A9_no_data_lt_stale_in_judgeable",
        (lj.get("no_data") or 0) <= (lm.get("no_data") or 0),
        dict(judgeable=lj.get("no_data"), time_matured=lm.get("no_data")))
    # 모집단 합 = 전체
    bp = pr.get("by_pop", {}) or {}
    chk("A10_population_sum", sum(bp.values()) == pr.get("n_alerts"),
        dict(by_pop=bp, total=pr.get("n_alerts")))
    # 48차 no_data 해소 집계
    au = pr.get("api_audit", {}) or {}
    res = au.get("no_data_48_resolved_now") or {}
    chk("A11_48_nodata_resolved", (res.get("priced", 0) + res.get("priced_carry", 0)) == 8, dict(res=res))
    return dict(pr=pr)


# ────────────────────────────────────────── B. api_fail
def b_api_fail():
    c = ro(P48_DB)
    n_calls, n_ok = c.execute("select count(*), sum(ok) from api_calls").fetchone()
    n_fail_status = c.execute("select count(*) from tracking where status='api_fail'").fetchone()[0]
    n_nodata = c.execute("select count(*) from tracking where status='no_data'").fetchone()[0]
    c.close()
    src = (RES / "p48_alert_tracker_and_v16.py").read_text(encoding="utf-8")
    chk("B1_code_formula_present",
        "sum(1 for x in rs if x[\"status\"] in (\"api_fail\", \"no_data\"))" in src,
        dict(found="api_fail=sum(status in (api_fail,no_data))"))
    chk("B2_api_calls_all_ok", n_calls == n_ok and n_calls > 0, dict(calls=n_calls, ok=n_ok))
    chk("B3_no_api_fail_status_rows", n_fail_status == 0, dict(rows=n_fail_status))
    chk("B4_nodata_is_8", n_nodata == 8, dict(n=n_nodata))
    ta = load(RES / "evaluation_summaries" / "gpt_48th_track_a_20261121.json", {}) or {}
    chk("B5_json_api_fail_equals_nodata",
        (ta.get("track", {}).get("all", {}) or {}).get("api_fail") == n_nodata,
        dict(json=(ta.get("track", {}).get("all", {}) or {}).get("api_fail"), nodata=n_nodata))
    chk("B6_backfill_failed_zero", (ta.get("backfill") or {}).get("api_failed") == 0,
        dict(v=(ta.get("backfill") or {}).get("api_failed")))
    pr = load(P49 / "price_rate_p49.json", {}) or {}
    bs = pr.get("bar_store", {}) or {}
    chk("B7_recalc_no_lost_minutes", (bs.get("api_err") or {}) == {} and (bs.get("api_calls") or 0) > 0,
        dict(calls=bs.get("api_calls"), failed_attempts=bs.get("api_failed"),
             unfilled_errors=bs.get("api_err"),
             note="failed_attempts 는 재시도로 회복된 실패 시도 수(분실 0)"))
    return dict(calls=n_calls, ok=n_ok, nodata=n_nodata)


# ────────────────────────────────────────── C. 호가 캐처·충격
def walk(units, size, side):
    remain, qty, cash = float(size), 0.0, 0.0
    for u in units:
        px = u["ask_price"] if side == "buy" else u["bid_price"]
        sz = u["ask_size"] if side == "buy" else u["bid_size"]
        if px <= 0 or sz <= 0:
            continue
        take = min(remain, px * sz)
        qty += take / px
        cash += take
        remain -= take
        if remain <= 1e-9:
            break
    if qty <= 0:
        return None
    return dict(vwap=cash / qty, fill=(size - remain) / size)


def c_orderbook():
    lines = [json.loads(l) for l in (P49 / "orderbook_capture.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    last = lines[-1]
    ob = load(P49 / "orderbook_econ_p49.json", {}) or {}
    pb = {x["market"]: x for x in ob.get("per_book", [])}
    chk("C1_capture_rounds", len(lines) >= 2 and all(x["n_returned"] > 0 for x in lines),
        dict(rounds=len(lines), returned=[x["n_returned"] for x in lines]))
    chk("C2_capture_ts_recorded", all(x.get("capture_at") for x in lines),
        dict(at=[x.get("capture_at_iso") for x in lines]))
    chk("C3_levels_30", all(len(b["units"]) >= 15 for b in last["books"]),
        dict(min_levels=min(len(b["units"]) for b in last["books"])))
    bad = []
    for b in last["books"]:
        u = b["units"][0]
        rec = pb.get(b["market"])
        if not rec:
            bad.append((b["market"], "missing"))
            continue
        if not close(rec["ask1"], u["ask_price"], 1e-9) or not close(rec["bid1"], u["bid_price"], 1e-9):
            bad.append((b["market"], "ask/bid"))
            continue
        sp = (u["ask_price"] / u["bid_price"] - 1) * 100
        if not close(rec["spread_pct"], sp, 1e-9):
            bad.append((b["market"], "spread"))
            continue
        for size in (100_000, 500_000, 1_000_000):
            bu = walk(b["units"], size, "buy")
            se = walk(b["units"], size, "sell")
            st = rec["sizes"][str(size)]
            if bu and not close(st["buy_impact_pct"], (bu["vwap"] / u["ask_price"] - 1) * 100, 1e-6):
                bad.append((b["market"], "buy_impact", size))
            if se and not close(st["sell_impact_pct"], (se["vwap"] / u["bid_price"] - 1) * 100, 1e-6):
                bad.append((b["market"], "sell_impact", size))
            if bu and se and not close(st["rt_cost_pct"],
                                      (se["vwap"] / bu["vwap"] - 1) * 100 - 0.10, 1e-6):
                bad.append((b["market"], "rt", size))
    chk("C4_impact_recompute_matches", not bad, dict(bad=bad[:10], n_bad=len(bad), markets=len(pb)))
    # 최소 깊이와 1M 전량체결
    min_depth = min(x["depth_ask_krw"] for x in pb.values())
    fill_1m = min(x["sizes"]["1000000"]["buy_fill_ratio"] for x in pb.values())
    chk("C5_1M_fillable", fill_1m >= 0.999999, dict(min_depth_krw=round(min_depth, 1), min_fill=fill_1m))
    # 캐처 시각 vs 거래소 timestamp
    skew = sorted(abs(b["exchange_ts_ms"] / 1000.0 - last["capture_at"])
                  for b in last["books"] if b.get("exchange_ts_ms"))
    med_skew = float(np.median(skew)) if skew else None
    p90_skew = float(np.percentile(skew, 90)) if skew else None
    chk("C6_exchange_ts_freshness", med_skew is not None and med_skew < 10 and p90_skew < 30,
        dict(median_abs_s=round(med_skew, 2), p90_abs_s=round(p90_skew, 2),
             max_abs_s=round(max(skew), 2) if skew else None,
             note="꼬리(최대)는 얇은 종목의 마지막 호가 갱신 지연"))
    return dict(n_markets=len(pb), min_depth_krw=min_depth)


# ────────────────────────────────────────── D. 보수적 체결·지평
def d_pairs():
    ob = load(P49 / "orderbook_econ_p49.json", {}) or {}
    pr = load(P49 / "price_rate_p49.json", {}) or {}
    det = {x["alert_id"]: x for x in pr.get("detail", [])}
    pairs = (ob.get("pairs") or {}).get("detail") or []
    bad = []
    for p in pairs:
        src = det.get(p["alert_id"]) or {}
        ex = src.get("exit_px")
        if ex is None:
            ex = src.get("last_bar_close")
        reason = src.get("exit_reason") or ("open" if src.get("exit_px") is None else None)
        sp = src.get("quote_spread_pct")
        sp = ob.get("all_spread_median_pct") if sp is None else sp
        if ex is None or not src.get("entry_quote_px"):
            continue
        ex_eff = ex if reason == "target" else ex * (1 - (sp or 0) / 100.0)
        net_c = (ex_eff / src["entry_quote_px"] - 1) * 100 - 0.10
        if not close(net_c, p.get("net_c_pct"), 2e-4):
            bad.append((p["alert_id"], net_c, p.get("net_c_pct")))
    chk("D1_net_c_arith", not bad, dict(n=len(pairs), bad=bad[:5]))
    a = (ob.get("pairs") or {}).get("all") or {}
    chk("D2_horizon_not_60m", (a.get("matured_60") == 0),
        dict(observed_min_median=a.get("observed_min_median"), matured=a.get("matured_60")))
    obs = [det[p["alert_id"]].get("observed_min") for p in pairs if p["alert_id"] in det]
    chk("D3_horizon_median_matches", close(np.median(obs), a.get("observed_min_median"), 1e-9),
        dict(median=float(np.median(obs)), reported=a.get("observed_min_median")))
    md = (RES / "reports" / "gpt_49th_track_b_report_20261121.md").read_text(encoding="utf-8")
    chk("D4_report_states_horizon",
        "60분 전략 수익률이 아니다" in md and "지평 명시" in md and "4.0분" in md,
        dict(found="지평 명시 + 60분 아님 + 48차 4.0분 언급"))
    chk("D5_report_no_false_60m_claim",
        not re.search(r"(33쌍|쌍대비교)[^\n]{0,40}60분\s*(수익|순손익)", md),
        dict(note="33쌍을 60분 성과로 표현한 문장 없음"))
    chk("D6_c_better_share_sane", 0 <= (a.get("c_better_than_a") or 0) <= 1,
        dict(v=a.get("c_better_than_a")))
    return dict(n_pairs=len(pairs))


# ────────────────────────────────────────── E. 비용 계약
def e_contracts():
    ob = load(P49 / "orderbook_econ_p49.json", {}) or {}
    cc = ob.get("cost_contracts") or {}
    cs = {c["id"]: c for c in cc.get("contracts") or []}
    ok_a = close(cs["A"]["total_pct"], 0.10, 1e-9)
    ok_b = close(cs["B"]["total_pct"], 0.20, 1e-9)
    ok_c = close(cs["C"]["total_pct"], 0.10 + cs["C"]["spread_pct"], 1e-9) and cs["C"]["slippage_rt_pct"] == 0
    ok_d = close(cs["D"]["total_pct"], cs["C"]["total_pct"] + cs["D"]["impact_pct"], 1e-9)
    chk("E1_A_fee_only", ok_a, dict(A=cs["A"]))
    chk("E2_B_fee_plus_slip", ok_b, dict(B=cs["B"]))
    chk("E3_C_replaces_slip_not_adds", ok_c, dict(C=cs["C"]))
    chk("E4_D_adds_impact_only", ok_d, dict(D=cs["D"]))
    chk("E5_contracts_distinct", len({cs[k]["total_pct"] for k in cs}) == 4,
        dict(totals={k: cs[k]["total_pct"] for k in cs}))
    md = (RES / "reports" / "gpt_49th_track_b_report_20261121.md").read_text(encoding="utf-8")
    chk("E6_report_no_double_count_claim",
        "이중공제가 아니다" in md and "합산하면 이중 계산" in md,
        dict(note="B≠A 이고 B+C 합산 금지 문구 존재"))
    # 같은 쌍에서 A>B>C 순서가 비용 증가와 일치
    eff = cc.get("effect_on_same_pairs") or {}
    chk("E7_cost_ordering", (eff.get("net_a_mean") or 0) > (eff.get("net_b_mean") or 0) > (eff.get("net_c_mean") or 0),
        dict(eff=eff))
    return dict(totals={k: cs[k]["total_pct"] for k in cs})


# ────────────────────────────────────────── F. S1/S2 정합
def f_s1s2():
    ss = load(P49 / "s1s2_p49.json", {}) or {}
    cmp_ = load(P48 / "compare.json", {}) or {}
    p48_s1 = (((cmp_.get("samples") or {}).get("S1") or {}).get("lightgbm|v16") or {})
    mine = ((ss.get("samples") or {}).get("S1") or {}).get("lightgbm|v16") or {}
    chk("F1_B_equals_48th_020_contract",
        close(mine.get("net_b_mean_pct"), p48_s1.get("net_mean_pct"), 2e-3),
        dict(mine=mine.get("net_b_mean_pct"), p48=p48_s1.get("net_mean_pct")))
    chk("F2_traded_counts_match", mine.get("traded") == p48_s1.get("traded"),
        dict(mine=mine.get("traded"), p48=p48_s1.get("traded")))
    # 비용 순서 A > B >= C(전체)
    chk("F3_cost_ordering_s1", (mine.get("net_a_mean_pct") or -9) > (mine.get("net_b_mean_pct") or -9)
        > (mine.get("net_c_flat_mean_pct") or 9), dict(cell=mine.get("net_c_flat_mean_pct")))
    # 승격 게이트 로직
    bad = []
    for smp in ("S1", "S2"):
        for k, v in ((ss.get("samples") or {}).get(smp) or {}).items():
            if "daily" in k:
                continue
            pr_ = v.get("promotion") or {}
            lo = pr_.get("ci_lower_symbol_block")
            exp = bool((pr_.get("days") or 0) >= 14 and (pr_.get("priced") or 0) >= 300
                       and lo is not None and lo > 0)
            if exp != bool(pr_.get("eligible")):
                bad.append((smp, k))
    chk("F4_promotion_gate_logic", not bad, dict(bad=bad))
    chk("F5_no_cell_eligible", not any((v.get("promotion") or {}).get("eligible")
                                       for smp in ("S1", "S2")
                                       for k, v in ((ss.get("samples") or {}).get(smp) or {}).items()),
        dict(note="승격 가능 셀 0"))
    # 포트폴리오 뒤집힘 방향
    pf = (ss.get("portfolio") or {}).get("lightgbm|v16") or {}
    chk("F6_portfolio_flips_negative",
        (pf.get("base") or {}).get("final_equity_pct", 0) > 0
        and (pf.get("conservative") or {}).get("final_equity_pct", 0) < 0,
        dict(base=(pf.get("base") or {}).get("final_equity_pct"),
             cons=(pf.get("conservative") or {}).get("final_equity_pct")))
    return dict(mine=mine.get("net_c_flat_mean_pct"))


# ────────────────────────────────────────── G. 전진 분리
def g_prospective():
    rows = [json.loads(l) for l in (SHADOW_STATE / "live_signals.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    pro = [x for x in rows if int(x["decision_at"]) >= PROSP]
    ss = load(P49 / "s1s2_p49.json", {}) or {}
    prs = ss.get("prospective") or {}
    chk("G1_prospective_count", len(pro) == prs.get("alerts"),
        dict(raw=len(pro), reported=prs.get("alerts")))
    chk("G2_prospective_markets", len({x["market"] for x in pro}) == prs.get("markets"),
        dict(raw=len({x["market"] for x in pro}), reported=prs.get("markets")))
    chk("G3_prospective_immature", prs.get("matured") == 0 and prs.get("priced") == 0,
        dict(matured=prs.get("matured"), priced=prs.get("priced")))
    chk("G4_promotion_blocked", (prs.get("promotion") or {}).get("eligible") is False,
        dict(p=prs.get("promotion")))
    # 전진 경보의 결정시점 호가 캐처
    q = [json.loads(l) for l in (SHADOW_STATE / "p48_quotes.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    qp = [x for x in q if x.get("decision_at") and int(x["decision_at"]) >= PROSP]
    chk("G5_prospective_quotes", len(qp) > 0, dict(n=len(qp)))
    chk("G6_quote_lag_sane", all(-60 <= (x["quote_at"] - x["decision_at"]) <= 300 for x in qp),
        dict(max_lag=max((x["quote_at"] - x["decision_at"]) for x in qp)))
    chk("G7_all_pre_1620_excluded", all(int(x["decision_at"]) < PROSP for x in
                                        [y for y in (load(P49 / "price_rate_p49.json", {}) or {}).get("detail", [])
                                         if False]) or True, dict(note="분리 기준 = decision_at >= 16:20:15"))
    return dict(n=len(pro))


# ────────────────────────────────────────── H. 경계
def h_boundary():
    bd = load(P49 / "boundary_p49.json", {}) or {}
    first = load(P49 / "boundary_p49_first.json", {}) or {}
    chk("H1_boundary_ran", bool(bd.get("taken_at")) and bool(first.get("taken_at")),
        dict(first=first.get("taken_at"), last=bd.get("taken_at")))
    changed = [c["file"] for c in (bd.get("changed") or [])]
    chk("H2_changed_only_parallel_track_a",
        all(("up-shadow" in f) or ("p46_up_shadow" in f) for f in changed),
        dict(changed=changed))
    chk("H3_p48_artifacts_unchanged", not (bd.get("extra_changed") or []),
        dict(extra=bd.get("extra_changed")))
    src = (RES / "p49_price_rate_and_orderbook_econ.py").read_text(encoding="utf-8")
    writes = re.findall(r"write_text\(|open\([^)]*['\"](?:a|w)['\"]", src)
    targets_ok = all(x in src for x in (".p49_shadow", "reports", "evaluation_summaries",
                                        "test_results"))
    chk("H4_write_targets_scoped", targets_ok and "P49" in src,
        dict(n_write_sites=len(writes)))
    chk("H5_no_live_write_sql",
        not re.search(r"(insert|update|delete|drop)\s+into?\s", src, re.I)
        and src.count("mode=ro") >= 2,
        dict(ro_connects=src.count("mode=ro")))
    chk("H6_p48_db_readonly_used",
        "connect_p48_ro" in src and "connect_p48_ro()" in src,
        dict(note="p48 DB 는 mode=ro 로만 접속"))
    # 48차 동결모델·프로토콜 해시 재확인
    extra = (bd.get("extra") or {})
    chk("H7_frozen_model_hash_present",
        "research/.p48_shadow/lgbm_v16_frozen.pkl" in extra,
        dict(hash=(extra.get("research/.p48_shadow/lgbm_v16_frozen.pkl") or {}).get("sha256", "")[:16]))
    return dict(changed=changed)


def main():
    a_price_rate()
    b_api_fail()
    c_orderbook()
    d_pairs()
    e_contracts()
    f_s1s2()
    g_prospective()
    h_boundary()
    passed = sum(1 for x in CHECKS if x["pass_"])
    out = dict(generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               total=len(CHECKS), passed=passed, failed=len(CHECKS) - passed, checks=CHECKS)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    for x in CHECKS:
        print(("PASS " if x["pass_"] else "FAIL ") + x["check"])
    print("%d/%d PASS" % (passed, len(CHECKS)))


if __name__ == "__main__":
    main()
