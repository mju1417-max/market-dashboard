#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_sparse_grid.py — sparse_grid 연구 경로 단위 검증(21차 §3-2·3-3·3-4).

전부 PASS 해야 한다(exit 0). 실패하면 exit 2 + 실패 항목 출력.

  A. 격자·필드 정합(실데이터 KRW-PYUSD·KRW-USDG): observed_close/ltp/무거래/경과시간/
     60분 창 지표/거래대금 NULL 규칙을 원본 캔들과 다시 대조
  B. 누수 5원칙(합성 데이터 + 실데이터 불변식)
     L1 다음 체결가 소급 금지, L2 미래 캔들 고저 사용 금지, L3 무거래 가상종가 오용 금지,
     L4 수집 누락을 무거래로 간주 금지, L5 미래 체결 기반 유동성 등급 금지(+봉 완성 전 확정 금지)
  C. 라벨 규칙: 동일 1분봉 익절·손절 동시 → 손절 우선+모호성 집계, 기간 내 무거래 → 검열,
     수수료 반영
  D. continuous_121 과의 정의 일치(밀집 구간에서 두 라벨이 같은 곳/다른 곳의 이유)
  E. 운영 DB 무변경(합성 봉 0, mode=ro) · 패널 불변식
  F. 22차 P0-1: 상태 분류 상호배타·합계 일치(891 불일치 재발 방지) · 마켓 통계 정합
  H. 23차 1~2순위: 예산 단위(시장 전체 vs 종목별)·6지표 분리·85vs80·x_zvol 55분 지연·A-1 분할
  S. 25차 P0-3 샤딩: 샤드 무결성·해시, 통합 폐합·중복 0, 중단/재개, 실패 시 원본 보존,
     프루닝 가드·복원, 용량(파일+WAL) 감시, MANIFEST 재현성
  V. 24차 P0-1 v2 수정: ①현재 창 정렬 단위검사 ②online_evaluator 파리티(84,756분)
     ③v1 보존·비교 ④@market 10/day 재평가 정합 ⑤미래 누수 회귀 ⑥DB 파일 위생(512MiB 상한)

사용: python3 research/verify_sparse_grid.py [--json research/sparse_grid_verify_20261120.json]
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
R = WS / "research"
sys.path.insert(0, str(R))
import sparse_grid as SG          # noqa: E402
import auto_researcher as AR      # noqa: E402
import sparse_shards as SHX       # noqa: E402  (25차 P0-3 샤딩 계층)

KST = timezone(timedelta(hours=9))
OP = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
SG_DB = R / "sparse_grid.db"
OUT = R / "sparse_grid_verify_20261120.json"
T0 = int(datetime(2026, 11, 9, 7, 0, tzinfo=KST).timestamp())


def candles(market, t0, t1):
    c = sqlite3.connect(f"file:{OP}?mode=ro", uri=True)
    rows = c.execute("select ts_kst,high,low,close,trade_price from candles_1m where market=?"
                     " and ts_kst>=? and ts_kst<? order by ts_kst",
                     (market, _k(t0), _k(t1))).fetchall()
    c.close()
    out = {}
    for ts, hi, lo, cl, tv in rows:
        ep = int(datetime.strptime(ts[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
        out[ep] = (hi, lo, cl, tv)
    return out


def _k(ep):
    return datetime.fromtimestamp(ep, KST).strftime("%Y-%m-%dT%H:%M:%S")


def synth(n, start=T0, price=100.0, step=0.0, vol=2e6):
    """1분 간격 합성 캔들(전 분 체결). step>0 이면 우상향. vol 은 기존 기준선(60분 10억) 통과용."""
    ts = np.array([start + i * 60 for i in range(n)], dtype=np.int64)
    cl = price * (1 + step) ** np.arange(n)
    o = cl.copy()
    h = cl * 1.001
    l = cl * 0.999
    v = np.full(n, vol)
    tv = cl * v
    return dict(ts=ts, o=o, h=h, l=l, c=cl, v=v, tv=tv)


def grid_of(A, t0, t1, **kw):
    g = SG.build_grid(A["ts"], A["o"], A["h"], A["l"], A["c"], A["v"], A["tv"], t0, t1, **kw)
    g["hi"] = np.full(g["n"], np.nan)
    g["lo"] = np.full(g["n"], np.nan)
    g["close"] = np.full(g["n"], np.nan)
    idx = ((A["ts"] - t0) // 60).astype(np.int64)
    ok = (idx >= 0) & (idx < g["n"])
    g["hi"][idx[ok]] = A["h"][ok]
    g["lo"][idx[ok]] = A["l"][ok]
    g["close"][idx[ok]] = A["c"][ok]
    g = SG.grid_derived(g)
    return SG.sparse_feats(g)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=str(OUT))
    a = ap.parse_args(argv)
    checks = []

    def chk(name, ok, detail=""):
        checks.append(dict(check=name, ok=bool(ok), detail=str(detail)[:400]))

    # ── A. 격자·필드 정합
    for m in ("KRW-PYUSD", "KRW-USDG"):
        lo, hi = T0, T0 + 6 * 3600
        cs = candles(m, lo, hi)
        A = dict(ts=np.array(sorted(cs), np.int64),
                 o=np.array([cs[t][2] for t in sorted(cs)]),
                 h=np.array([cs[t][0] for t in sorted(cs)]),
                 l=np.array([cs[t][1] for t in sorted(cs)]),
                 c=np.array([cs[t][2] for t in sorted(cs)]),
                 v=np.ones(len(cs)), tv=np.array([cs[t][3] for t in sorted(cs)]))
        g = grid_of(A, lo, hi)
        n = g["n"]
        idx = ((A["ts"] - lo) // 60).astype(np.int64)
        has = np.zeros(n, bool)
        has[idx] = True
        chk(f"A1 {m} observed_close NULL ⇔ 봉 없음", bool((( ~np.isnan(g["obs"])) == has).all()))
        # last_trade_price = 그 시점까지의 마지막 체결 종가
        ok_ltp = True
        last = None
        for i in range(n):
            if has[i]:
                last = g["obs"][i]
            exp = np.nan if last is None else last
            if not ((np.isnan(exp) and np.isnan(g["ltp"][i])) or abs(exp - g["ltp"][i]) < 1e-9):
                ok_ltp = False
                break
        chk(f"A2 {m} last_trade_price = forward fill", ok_ltp)
        chk(f"A3 {m} 무거래 분은 가상 종가 없음", bool((g["no_trade"] <= ~has).all()))
        mslt_ok = True
        last_i = -1
        for i in range(n):
            if has[i]:
                last_i = i
            exp = i - last_i if last_i >= 0 else -1
            if exp != g["mslt"][i]:
                mslt_ok = False
                break
        chk(f"A4 {m} minutes_since_last_trade 일치", mslt_ok)
        act_ok, tv_ok = True, True
        tv_min = np.zeros(n)
        tv_min[idx] = A["tv"]                      # 분 단위 거래대금(봉 없는 분은 0)
        for i in range(n):
            a60 = max(0, i - 59)
            if int(has[a60:i + 1].sum()) != int(g["active60"][i]):
                act_ok = False
            if not g["unresolved"][a60:i + 1].any():
                exp = float(tv_min[a60:i + 1].sum())
                if not (np.isfinite(g["tv60"][i]) and abs(g["tv60"][i] - exp) < 1e-6):
                    tv_ok = False
        chk(f"A5 {m} active_minutes_60 = 창 내 체결 분 수", act_ok)
        chk(f"A6 {m} turnover_60m = 실제 체결 거래대금 합(unresolved 창은 NULL)", tv_ok)
        # 무거래만 있는 창은 0, 누락/미확인 포함 창은 NULL
        g2 = grid_of(A, lo, hi, missing_minutes={lo + 600})
        i = (lo + 700 - lo) // 60
        chk(f"A7 {m} 누락 포함 창 거래대금 NULL(≠0)", np.isnan(g2["tv60"][i]) or g2["missing"][i],
            f"tv60={g2['tv60'][i]}")

    # ── B. 누수 5원칙
    A = synth(400, step=0.001)
    full = grid_of(A, T0, T0 + 400 * 60)
    cut = synth(200, step=0.001)
    part = grid_of(cut, T0, T0 + 400 * 60)
    L1 = np.array_equal(np.nan_to_num(full["ltp"][:200], nan=-1), np.nan_to_num(part["ltp"][:200], nan=-1))
    chk("L1 미래 체결가 소급 금지(뒤 데이터 제거해도 과거 ltp 동일)", L1)
    L2 = (np.array_equal(np.nan_to_num(full["r5"][:200], nan=-9), np.nan_to_num(part["r5"][:200], nan=-9))
          and np.array_equal(np.nan_to_num(full["zvol"][:200], nan=-9), np.nan_to_num(part["zvol"][:200], nan=-9)))
    chk("L2 미래 캔들 고저·거래대금 사용 금지(특징 불변)", L2)
    ok3 = True
    for i in range(full["n"]):
        lb = SG._label_row(full, i)
        if not full["has"][i] and (lb[0] is not None or lb[2] is not True):
            ok3 = False
    chk("L3 무거래 분 가상종가로 진입/라벨 금지", ok3)
    g4 = grid_of(A, T0, T0 + 400 * 60, missing_minutes={T0 + 300 * 60})
    i4 = (T0 + 300 * 60 - T0) // 60
    chk("L4 수집 누락 → 거래대금 0 아님(NULL)·플래그 분리",
        bool(g4["missing"][i4] and np.isnan(g4["tv60"][i4]) and not g4["no_trade"][i4]),
        f"missing={g4['missing'][i4]} tv60={g4['tv60'][i4]} no_trade={g4['no_trade'][i4]}")
    L5 = (np.array_equal(full["active60"][:200], part["active60"][:200])
          and np.array_equal(np.nan_to_num(full["tv60"][:200], nan=-1),
                             np.nan_to_num(part["tv60"][:200], nan=-1)))
    chk("L5 유동성 등급(60분 체결 수·거래대금)은 과거만 사용", L5)
    # 봉 완성 전 확정 금지: 격자는 마지막 분 이전까지만 만들고, 미완성 분은 라벨 검열
    g6 = grid_of(A, T0, T0 + 200 * 60)
    chk("L6 라벨 창이 데이터 끝을 넘으면 검열", SG._label_row(g6, g6["n"] - 10)[2] is True)

    # ── C. 라벨 규칙
    ent = 100.0
    lab, code, amb, net = SG.label_forward_bars(ent, np.array([101.0, 106.0]), np.array([99.0, 98.5]), 105.0)
    chk("C1 익절 먼저 → lab 1", lab == 1 and code == "tp", f"{lab} {code} {net}")
    lab, code, amb, net = SG.label_forward_bars(ent, np.array([101.0, 104.0]), np.array([99.0, 96.5]), 100.0)
    chk("C2 손절 먼저 → lab 0", lab == 0 and code == "sl", f"{lab} {code}")
    lab, code, amb, net = SG.label_forward_bars(ent, np.array([106.0]), np.array([96.0]), 100.0)
    chk("C3 동일 1분봉 동시 충족 → 손절 우선 + ambiguous=1",
        lab == 0 and code == "sl_same_bar" and amb == 1, f"{lab} {code} amb={amb}")
    lab, code, amb, net = SG.label_forward_bars(ent, np.array([]), np.array([]), None)
    chk("C4 기간 내 무거래 → 검열(None), 가격변화 0 처리 금지", lab is None and code == "no_trade_in_window")
    lab, code, amb, net = SG.label_forward_bars(ent, np.array([101.0]), np.array([95.0]), 103.0)
    chk("C5 수수료 반영(net = -3% - 0.20%)", abs(net - (-3.20)) < 1e-9, net)

    # ── D. continuous_121 정의 일치(밀집 구간)
    A = synth(300, step=0.0005)         # 매분 체결·우상향
    rows = AR.panel_rows("UP", "KRW-T", A, T0, T0 + 300 * 60, None)
    g = grid_of(A, T0, T0 + 300 * 60)
    same = diff = 0
    for r in rows[:20]:
        i = (int(r[2]) - T0) // 60
        if i + 60 >= g["n"]:
            continue
        sl = SG._label_row(g, i)[0]
        if r[25] == sl:
            same += 1
        else:
            diff += 1
    chk("D1 밀집 구간에서 continuous·sparse 라벨 일치(우상향)", diff == 0 and same > 0, f"same={same} diff={diff}")
    A2 = synth(300, step=-0.0002)       # 하락: 둘 다 0
    rows2 = AR.panel_rows("UP", "KRW-T2", A2, T0, T0 + 300 * 60, None)
    g2 = grid_of(A2, T0, T0 + 300 * 60)
    okd = all(r[25] == 0 for r in rows2[:20]) and all(SG._label_row(g2, (int(r[2]) - T0) // 60)[0] == 0
                                                      for r in rows2[:20] if (int(r[2]) - T0) // 60 + 60 < g2["n"])
    chk("D2 하락 구간 라벨 0 일치", okd)

    # ── E. 운영 DB 무변경·패널 불변식
    c = sqlite3.connect(f"file:{OP}?mode=ro", uri=True)
    bad = c.execute("select count(*) from candles_1m where volume<=0").fetchone()[0]
    zero_tv = c.execute("select count(*) from candles_1m where trade_price=0").fetchone()[0]
    chk("E1 운영 DB 합성(0거래) 봉 0건 — volume<=0", bad == 0,
        f"volume<=0={bad} (trade_price=0 은 BTT·XEC 초소액 체결의 API 반올림 {zero_tv}건)")
    c.close()
    src = (R / "sparse_grid.py").read_text(encoding="utf-8")
    chk("E2 sparse_grid.py 는 운영 DB 를 mode=ro 로만 연다",
        "connect(OP_DB, ro=True)" in src and "mode=ro" in src)
    # 25차 P0-3: 패널 전체 검사는 **통합 리더**(활성 + 검증된 샤드)로 한다 — 프루닝 여부와 무관하게 같은 집합.
    sg = SHX.open_panel(readonly=True)
    n_bad = sg.execute("select count(*) from panel_view_all where lab is not null and observed_close is null").fetchone()[0]
    n_neg = sg.execute("select count(*) from panel_view_all where turnover_5m<0 or turnover_60m<0").fetchone()[0]
    # 무거래 분이라도 5분 창의 다른 분이 체결됐으면 거래대금>0 이 정상 → 창 전체가 무거래일 때만 0
    n_nt_tv = sg.execute("""select count(*) from panel_view_all where is_no_trade=1 and turnover_5m>0
                            and active_minutes_60=0 and minutes_since_last_trade>=5""").fetchone()[0]
    chk("E3 라벨 행은 모두 실제 체결 종가 존재", n_bad == 0, n_bad)
    chk("E4 거래대금 음수 0 · 무거래 분 단독 거래대금>0 없음", n_neg == 0 and n_nt_tv == 0,
        f"neg={n_neg} nt_tv={n_nt_tv}")
    # ── F. 22차 P0-1 — 상태 분류 상호배타·합계 일치(891 불일치 방지)
    #  배경: 2026-11-20 이전에는 상폐 2종목(KRW-SOPH 499 + KRW-ZIL 392 = 891)의 **실제 체결 분**이
    #        is_unresolved=1 로도 찍혀 '체결'과 '판정불가'에 이중 계수됐다. 그래서
    #        COUNT(*)=4,221,960 인데 세 상태 합은 4,222,851(차이 +891)이었다.
    tot = sg.execute("select count(*) from panel_all").fetchone()[0]
    parts = sg.execute("select"
                       " (select count(*) from panel_all where observed_close is not null),"
                       " (select count(*) from panel_all where is_no_trade=1),"
                       " (select count(*) from panel_all where is_missing_fetch=1 or is_unresolved=1)"
                       ).fetchone()
    chk("F1 전체 격자 수 == 세 상태 합(차이 0)", tot == sum(parts),
        f"total={tot} traded={parts[0]} no_trade={parts[1]} missing|unres={parts[2]} diff={tot - sum(parts)}")
    per_w = sg.execute("select window, count(*), sum(observed_close is not null), sum(is_no_trade),"
                       " sum(case when observed_close is null and (is_unresolved=1 or is_missing_fetch=1)"
                       " then 1 else 0 end) from panel_view_all group by window").fetchall()
    chk("F1b 창별(dev·hold) 격자 수 == 상태 합",
        all(r[1] == r[2] + r[3] + r[4] for r in per_w),
        "; ".join(f"{r[0]}: {r[1]}={r[2]}+{r[3]}+{r[4]}" for r in per_w))
    ov = sg.execute("select"
                    " (select count(*) from panel_all where observed_close is not null and is_no_trade=1),"
                    " (select count(*) from panel_all where observed_close is not null and (is_unresolved=1 or is_missing_fetch=1)),"
                    " (select count(*) from panel_all where is_no_trade=1 and (is_unresolved=1 or is_missing_fetch=1))"
                    ).fetchone()
    chk("F2 상태 상호배타(체결∩무거래 · 체결∩판정불가 · 무거래∩판정불가 = 0)",
        tuple(ov) == (0, 0, 0), f"traded∩nt={ov[0]} traded∩unres={ov[1]} nt∩unres={ov[2]}")
    vw = sg.execute("select count(*), sum(state='invalid') from panel_state_all").fetchone()
    chk("F2b 상태 뷰(sparse_grid_state) 행수 == 패널 · invalid 0",
        vw[0] == tot and (vw[1] or 0) == 0, f"view={vw[0]} panel={tot} invalid={vw[1]}")
    # build_grid 단위: 상폐 플래그(unresolved_market=True) 에서도 체결 분은 판정불가가 아니어야 한다
    A = synth(400)
    keep = np.r_[0:100, 110:400]
    A2 = {k: v[keep] for k, v in A.items()}
    gu = grid_of(A2, T0, T0 + 400 * 60, unresolved_market=True)
    ok_u = bool((~gu["unresolved"][gu["has"]]).all() and gu["unresolved"][~gu["has"]].all()
                and not gu["no_trade"].any())
    chk("F3 상폐 시장 격자: 체결 분 unresolved=0 · 무체결 분 unresolved=1", ok_u,
        f"has&unres={int((gu['unresolved'] & gu['has']).sum())}"
        f" nohas&!unres={int((~gu['has'] & ~gu['unresolved']).sum())}")
    n_891 = sg.execute("select count(*) from panel_all where observed_close is not null"
                       " and is_unresolved=1").fetchone()[0]
    dl = sg.execute("select sum(observed_close is not null) from panel_view_all"
                    " where market in ('KRW-SOPH','KRW-ZIL') and window='dev'").fetchone()[0]
    chk("F4 상폐 2종목 체결 분이 판정불가로 이중 계수되지 않음(891 → 0)", n_891 == 0 and dl == 891,
        f"traded&unresolved={n_891} (기대 0) · 상폐 체결 분={dl} (기대 891)")
    ms = sg.execute("select window, count(*), sum(grid_minutes), sum(traded_minutes), sum(no_trade),"
                    " sum(missing_fetch), sum(unresolved) from sparse_grid_market_stats"
                    " group by window").fetchall()
    bad_ms = []
    for w, n, gmin, tdm, ntd, mss, unr in ms:
        pw = [r for r in per_w if r[0] == w][0]
        if not (gmin == pw[1] and tdm == pw[2] and ntd == pw[3] and (mss or 0) + (unr or 0) == pw[4]):
            bad_ms.append(dict(window=w, stats=[gmin, tdm, ntd, mss, unr], panel=list(pw[1:])))
    chk("F5 마켓 통계(grid/traded/no_trade/unresolved 합) == 패널 집계", not bad_ms, bad_ms)
    sg.close()

    # ── G. 22차 P0-2 — 공통 원장(common_ledger) 지표 정합
    import common_ledger as CL
    # G1: 한 사건에 신호 2개(30분 쿨다운을 넘긴 두 신호) → pairs=2·captured=1·중복매칭=1
    T = 2000000000
    d = dict(ts=np.array([T - 3000, T - 600, T + 3700], np.int64),
             lab=np.array([0, 1, 0], dtype=object), net=np.array([-3.2, 5.0, np.nan]),
             traded=np.array([True, True, True]), has_next=np.array([True, True, False]),
             r5=np.array([0.03, 0.0, 0.0]), p15=np.array([0.0, 0.0, 0.0]),
             zvol=np.array([0.0, 0.0, 0.0]), tv5=np.array([1e6, 1e6, 1e6]),
             tv60=np.array([1e9, 1e9, 1e9]))
    d["r5"][1] = 0.03          # 사건 분에도 신호가 났던 상황(같은 분 포착)
    d["p15"][1] = 0.0
    data = {"KRW-T": d}
    ev, ev_raw = CL.events(data)
    m = CL.evaluate(data, "ACCEL", 1, 1, ev, ev_raw)
    ok_g1 = (m["events"]["pairs"] == 2 and m["events"]["captured"] == 1
             and m["events"]["duplicate_matches"] == 1 and m["events"]["multi_signal_events"] == 1
             and m["events"]["first_capture"] == 1 and m["events"]["capture_same_minute"] == 0)
    chk("G1 사건 1개에 신호 2개 → pairs=2·captured=1·중복매칭=1·최초포착=1", ok_g1, m["events"])
    # G2: 일일 예산·쿨다운(30분) 단위
    day0 = (T + 9 * 3600) // 86400 * 86400 - 9 * 3600     # KST 00:00
    ts = np.array([day0 + 1800 + i * 1800 for i in range(14)], np.int64)   # 같은 날 30분 간격 14건
    sel = CL.select_fifo(ts)
    gaps = np.diff(ts[sel]) if len(sel) > 1 else np.array([3600])
    chk("G2 FIFO 선택: 일 10건 상한·쿨다운 1800초 이상", len(sel) == 10 and int(gaps.min()) >= 1800,
        f"selected={len(sel)} min_gap={int(gaps.min()) if len(gaps) else None}")
    # G3: 저장된 원장(JSON)의 분모·합계 정합
    bad3 = []
    for pth in (R / "common_ledger_dev_20261120.json", R / "common_ledger_hold_20261120.json"):
        if not pth.exists():
            continue
        doc = json.loads(pth.read_text(encoding="utf-8"))
        for meth, mv in doc["methods"].items():
            for rule, v in mv["rules"].items():
                ok = (v["signals_selected"] == v["labelled"] + v["censored"]
                      and v["tp"] + v["fp"] == v["labelled"]
                      and v["precision"]["den"] == v["labelled"]
                      and abs(v["per_day"]["fp"] - v["fp"] / doc["days"]) < 0.06
                      and v["signals_raw"] >= v["signals_selected"]
                      and v["events"]["captured"] <= v["events"]["dedup"]
                      and v["events"]["pairs"] - v["events"]["captured"] == v["events"]["duplicate_matches"])
                if not ok:
                    bad3.append(f"{pth.name}:{meth}:{rule}")
    chk("G3 원장 정합(선택=라벨+검열 · TP+FP=라벨 · 오탐/일=fp/일수 · pairs−captured=중복매칭)",
        not bad3, bad3)
    # G4: 21차 보고값(122.6 / 155.4) 재현 — 분모 차이 규명
    if (R / "common_ledger_dev_20261120.json").exists():
        rc = json.loads((R / "common_ledger_dev_20261120.json").read_text(encoding="utf-8"))["reconcile"]
        row = [r for r in rc["rows"] if r["rule"] == "ACCEL"][0]
        chk("G4 sparse ACCEL: 실측 오탐/일 122.6 = 21차 보고값 · 외삽 155.4 = GPT 22차 값",
            row["check"]["measured_matches_reported"] and row["check"]["extrapolation_matches_gpt"],
            f"measured={row['ledger_fp_per_day_measured']} worst={row['ledger_fp_worst_per_day']} "
            f"extrap={row['ledger_extrapolation']}")

    # ── H. 23차 1~2순위 — 예산 단위 정합·6지표 분리·공통 사건 비교
    # H1: 시장 전체 예산은 '전 종목 합계 하루 10건'이다(종목별 10건과 단위가 다르다)
    T = 2000000000
    day0 = (T + 9 * 3600) // 86400 * 86400 - 9 * 3600
    ts1 = np.array([day0 + 600 * (i + 1) for i in range(30)], np.int64)      # 같은 날 10분 간격 30건
    sym1 = np.array([i % 5 for i in range(30)], np.int64)                    # 5종목 교대
    k_mkt = CL.select_fifo_market(ts1, sym1, 10, 1800)
    k_sym = [len(CL.select_fifo(ts1[sym1 == s], 10, 1800)) for s in range(5)]
    chk("H1 시장 전체 예산: 하루 합계 10건(종목별 예산이면 5종목×10=최대 50건)",
        len(k_mkt) == 10 and sum(k_sym) > 10, f"market={len(k_mkt)} per_symbol_sum={sum(k_sym)}")
    # H2: 시장 전체 선택의 종목별 30분 쿨다운 준수
    by = {}
    for i in k_mkt:
        by.setdefault(int(sym1[i]), []).append(int(ts1[i]))
    bad_cd = [s for s, v in by.items() if len(v) > 1 and min(np.diff(sorted(v))) < 1800]
    chk("H2 시장 전체 예산에서도 종목별 30분 쿨다운은 유지", not bad_cd, bad_cd)
    # H3: 원장의 예산 단위 — 시장 단위 선택 수는 per_day×일수 이하, 종목 단위는 그보다 많을 수 있다
    pdev = R / "budget_audit_dev_20261120.json"
    if pdev.exists():
        bd = json.loads(pdev.read_text(encoding="utf-8"))["matrix"]
        bad3 = []
        for lab, blk in bd["blocks"].items():
            for rule, v in blk["budgets"]["market"].items():
                if v["signals_selected"] > 10 * bd["days"]:
                    bad3.append(f"{lab}:{rule}")
            for rule, v in blk["budgets"]["market"].items():
                if v["signals_selected"] > 0 and v["precision"] is None:
                    bad3.append(f"{lab}:{rule}:precision")
        chk("H3 예산 단위 재계산: 시장 전체 선택 수 ≤ 10×일수 · 정밀도 산출", not bad3, bad3)
        # H4: 6지표 분리 유지(같은 dict 안에서도 분모가 다르다)
        pr = json.loads((R / "precapture_detail_dev_20261120.json").read_text(encoding="utf-8"))
        bad4 = []
        for key, v in pr["detail"].items():
            m = v["metrics6"]
            if m["m1_signal_tp_precision"]["tp"] != v["precision"]["num"]:
                bad4.append(key + ":m1")
            if m["m3_event_capture"]["captured"] != v["captured"] or m["m3_event_capture"]["events"] != v["events"]:
                bad4.append(key + ":m3")
            m5 = m["m5_lead_bucket_precapture"]
            if not (m5["20min"]["n"] <= m5["10min"]["n"] <= m5["5min"]["n"]):
                bad4.append(key + ":m5order")
            if m["m4_decision_at_precapture"]["by_lag"]:
                lg = m["m4_decision_at_precapture"]["by_lag"]
                if not (lg["p90"]["captured"] <= lg["median"]["captured"] <= lg["p10"]["captured"]):
                    bad4.append(key + ":m4order")
            if v["captured"] != v["first_capture"] + v["capture_same_minute"]:
                bad4.append(key + ":85vs80")
        chk("H4 6지표 분리·정합(m1=TP/라벨 · m3=사건 포착 · m4/m5 lead 단조 · 포착=최초포착+같은분)",
            not bad4, bad4[:6])
    # H5: 85 vs 80 = 같은 분 포착 5건(정의 차이) — 사건 ID 로 확인
    if (R / "precapture_detail_dev_20261120.json").exists():
        d5 = json.loads((R / "precapture_detail_dev_20261120.json").read_text(encoding="utf-8"))
        v5 = d5["detail"]["A_continuous:ACCEL"]
        sm = v5["same_minute_events"]
        chk("H5 A_continuous ACCEL: 85 = 80 + 같은 분 포착 5건(사건 ID 5개 모두 lead_min=0)",
            v5["captured"] == v5["first_capture"] + v5["capture_same_minute"] == 85
            and len(sm) == 5 and all(x["market"].startswith("KRW-") for x in sm),
            [x["market"] for x in sm])
        chk("H5b 105쌍 중 사건 시작 **이후** 신호 0건(lead 분포 최소 0)",
            min(int(k) for k in v5["pairs_by_lead_min"].keys()) >= 0,
            v5["pairs_by_lead_min"])
    # H6: x_zvol 은 v2(현재 창)로 저장되고, v1(55분 전 창)은 x_zvol_v1 열에 보존된다
    #     — 24차 P0-1. 23차 발견당시의 '저장값==v1 수식' 기록은 .v1_snapshot 에 남아 있다.
    v1snap = R / ".v1_snapshot_20261120" / "same_time_dev_20261120.json"
    if v1snap.exists():
        st = json.loads(v1snap.read_text(encoding="utf-8"))["zvol_defect"]
        chk("H6 [v1 기록 보존] 23차 당시 저장값 = 55분 전 창 수식(rate 1.0) · zvol_equal 0.0",
            st["stored_equals_as_built_formula"]["rate"] == 1.0, st["stored_equals_as_built_formula"])
    # H7: A-1 공통 사건 비교의 분할 정합
    if (R / "common_events_dev_20261120.json").exists():
        a1 = json.loads((R / "common_events_dev_20261120.json").read_text(encoding="utf-8"))["a1a2"]
        bad7 = []
        for unit, v in a1["by_budget"].items():
            if sum(v["capture"].values()) != v["common_events"]:
                bad7.append(unit + ":capture_sum")
            if v["sparse_only_minute_in_continuous"] + v["sparse_only_minute_absent_from_continuous"] != v["sparse_only"]:
                bad7.append(unit + ":sparse_only_split")
            if v["common_events"] > min(a1["events_continuous"], a1["events_sparse"]):
                bad7.append(unit + ":common_gt_min")
        chk("H7 A-1/A-2 분할 정합(포착 사분면 합=공통사건 · sparse 단독=관측가능+관측불가)",
            not bad7, bad7)
    # ── V. 24차 P0-1 — x_zvol v2 수정(현재 창 정렬) 검증 5종
    # V1 단위: 합성 tv5 에서 v2 = (현재 창) / v1 = (55분 전 창) 수식이 loop·vector 양쪽에서 같다
    rng = np.random.RandomState(7)
    tv = rng.rand(300) * 1e6
    tv[120] = 5e9                      # 한 시점 급증
    gv = dict(n=len(tv), tv5=tv, ltp=100 + np.arange(len(tv)) * 0.01)
    f2 = SG.sparse_feats(gv, "v2")["zvol"]
    f1 = SG.sparse_feats(gv, "v1")["zvol"]
    z2, z1 = SG.zvol_series(tv, "v2"), SG.zvol_series(tv, "v1")

    def manual(i, cur):
        w = tv[i - 55:i + 1:5]
        num, base = (w[-1], w[:-1]) if cur else (w[0], w[1:])
        return (num - base.mean()) / base.std()
    ok_v1 = (np.nanmax(np.abs(f2 - z2)) == 0 and np.nanmax(np.abs(f1 - z1)) == 0
             and abs(z2[120] - manual(120, True)) < 1e-9
             and abs(z1[120] - manual(120, False)) < 1e-9)
    chk("V1 단위: z 분자 = 현재 5분 창(v2) / 55분 전 창(v1) — loop·vector·수계산 일치", ok_v1,
        f"v2@120={z2[120]:.4f} v1@120={z1[120]:.4f}")
    # V2 미래 누수 회귀: t+1 의 거래대금 급증이 z[t] 를 바꾸지 않는다
    z_cut = SG.zvol_series(tv[:121], "v2")
    chk("V2 미래 누수 회귀: t 이후 값 제거해도 z[t] 불변(분자=현재 창)",
        abs(z2[120] - z_cut[120]) < 1e-12,
        f"full={z2[120]:.6f} cut={z_cut[120]:.6f}")
    # V3 실데이터 현재 시점 정렬: 저장 x_zvol == v2 수식, x_zvol_v1 == v1 수식(샘플 마켓)
    sgv = SHX.open_panel(readonly=True)
    ptv = SHX.panel_table(sgv)
    sample = [r[0] for r in sgv.execute(
        f"select m.market from {ptv} p join pg_markets m on m.id=p.market_id"
        " where p.window_id=(select id from pg_windows where name='dev')"
        " group by m.market order by count(*) desc limit 6")]
    n_cmp = n_ok2 = n_ok1 = 0
    for m_ in sample:
        mid_ = SG._mkey(sgv, m_, create=False)
        wid_ = SG._wkey(sgv, "dev")
        rows = sgv.execute(f"select minute_ts,turnover_5m,x_zvol,x_zvol_v1 from {ptv}"
                           " where market_id=? and window_id=? order by minute_ts", (mid_, wid_)).fetchall()
        tvv = np.array([np.nan if r[1] is None else float(r[1]) for r in rows])
        e2, e1 = SG.zvol_series(tvv, "v2"), SG.zvol_series(tvv, "v1")
        s2 = np.array([np.nan if r[2] is None else float(r[2]) for r in rows])
        s1 = np.array([np.nan if r[3] is None else float(r[3]) for r in rows])
        msk = np.isfinite(s2) & np.isfinite(e2)
        n_cmp += int(msk.sum())
        n_ok2 += int(np.allclose(s2[msk], e2[msk], rtol=0, atol=1e-9))
        msk1 = np.isfinite(s1) & np.isfinite(e1)
        n_ok1 += int(np.allclose(s1[msk1], e1[msk1], rtol=0, atol=1e-9))
    sgv.close()
    chk("V3 실데이터: 저장 x_zvol == v2 수식 · x_zvol_v1 == v1 수식(샘플 6종목 전체 행 일치)",
        n_ok2 == len(sample) and n_ok1 == len(sample) and n_cmp > 50000,
        f"markets_ok={n_ok2}/{len(sample)} v1_ok={n_ok1}/{len(sample)} rows={n_cmp}")
    # V4 online_evaluator ZVOL 정의와 동일 시각 파리티(84,756분) — v1에서는 0% 였다
    st2 = R / "same_time_v2_20261120.json"
    st1 = R / ".v1_snapshot_20261120" / "same_time_dev_20261120.json"
    if st2.exists() and st1.exists():
        d2 = json.loads(st2.read_text(encoding="utf-8"))
        d1 = json.loads(st1.read_text(encoding="utf-8"))
        a2, a1 = d2["ACCEL"], d1["accel"]
        z2b, z1b = d2["ZVOL2.5"], d1["zvol"]
        ok4 = (a2["minutes_common"] == 84756 and z2b["minutes_common"] == 84756
               and z2b["feat"]["zvol_equal_rate"] == 1.0 and z1b["feat"]["zvol_equal_rate"] == 0.0
               and z2b["signal"]["both"] == z2b["signal"]["both"]
               and z2b["signal"]["continuous_only"] == 0 and z2b["signal"]["sparse_only"] == 0
               and a2["signal"] == a1["signal"])
        chk("V4 파리티: 같은 84,756분에서 zvol_equal 0.0→1.0 · ZVOL2.5 신호 양쪽 0건 차이", ok4,
            f"v1 zvol_equal={z1b['feat']['zvol_equal_rate']} v2={z2b['feat']['zvol_equal_rate']} "
            f"v2_signal={z2b['signal']} v1_signal={z1b['signal']}")
    else:
        chk("V4 파리티 파일 존재(same_time_v2 / v1 스냅샷)", False, "missing")
    # V5 v1/v2 비교 산출물: 같은 표본·같은 예산에서 나란히 있고, ACCEL(대조군)은 동일하다
    ev2 = R / "sparse_v2_eval_20261120.json"
    if ev2.exists():
        d = json.loads(ev2.read_text(encoding="utf-8"))
        bad = []
        for w, blk in d["windows"].items():
            ms = blk["methods"]
            for unit in ("market", "symbol"):
                for am in ("sparse_v1", "sparse_v2"):
                    v = ms[am]["rules"]["ACCEL"][unit]
                    if v["budget"]["unit"] != unit:
                        bad.append(f"{w}:{am}:unit")
                    if v["signals_selected"] > d["params"]["budget_per_day"] * blk["days"] * (302 if unit == "symbol" else 1):
                        bad.append(f"{w}:{am}:{unit}:cap")
                if ms["sparse_v1"]["rules"]["ACCEL"][unit]["signals_selected"] != \
                        ms["sparse_v2"]["rules"]["ACCEL"][unit]["signals_selected"]:
                    bad.append(f"{w}:{unit}:ACCEL+v1v2_mismatch")
            dz = blk["v1_to_v2_delta"]["ZVOL2.5:market"]
            if dz["signals_raw"]["v1"] == dz["signals_raw"]["v2"]:
                bad.append(f"{w}:ZVOL_no_change")
        chk("V5 v1↔v2 비교 산출물 정합(같은 표본·예산 단위 표기·ACCEL 대조군 동일·ZVOL 변화 있음)",
            not bad, bad[:6])
    else:
        chk("V5 v1↔v2 비교 산출물 존재", False, "missing")
    # V6 @market 10/day 재평가: 예산 소진일·선택 상한·정밀도 분모 정합
    if ev2.exists():
        d = json.loads(ev2.read_text(encoding="utf-8"))
        bad = []
        for w, blk in d["windows"].items():
            for am in ("continuous", "sparse_v1", "sparse_v2"):
                for rule, r in blk["methods"][am]["rules"].items():
                    v = r["market"]
                    if v["signals_selected"] > 10 * blk["days"]:
                        bad.append(f"{w}:{am}:{rule}:over_cap")
                    if v["precision_den"] != v["labelled"] or v["tp"] + v["fp"] != v["labelled"]:
                        bad.append(f"{w}:{am}:{rule}:den")
                    if v["days_at_cap"] > blk["days"]:
                        bad.append(f"{w}:{am}:{rule}:days")
        chk("V6 @market 10/day 재평가 정합(선택≤10×일수 · 정밀도 분모=라벨 · 소진일≤일수)",
            not bad, bad[:6])
    # V7 DB 파일 위생 — 2026-11-20 15:00 이전 파일이 512MiB 상한에서 잘려 page_count 가
    #     실제 파일과 어긋났다(체크포인트 불가·쓰기 실패). 압축 패널로 재구축한 뒤 재발 방지 검사.
    import os
    sz = os.path.getsize(SG_DB)
    sgc = sqlite3.connect(f"file:{SG_DB}?mode=ro", uri=True, timeout=30)
    pc = sgc.execute("pragma page_count").fetchone()[0]
    ps = sgc.execute("pragma page_size").fetchone()[0]
    ing = sgc.execute("pragma quick_check").fetchone()[0]
    sgc.close()
    chk("V7 DB 파일 위생: page_count×page_size == 파일크기 · <512MiB · quick_check ok",
        pc * ps == sz and sz < 512 * 1024 * 1024 and ing == "ok",
        f"pages={pc}×{ps}={pc*ps} file={sz} check={ing}")

    # ── S. 25차 P0-3 — 시간 단위 샤딩/아카이브 계층(GPT §4 6원칙)
    import shutil
    import datetime as _dt
    tmpd = R / ".shard_verify_tmp"

    def _make_synth(path: Path, days=2, markets=3, rows_per_day=300):
        """합성 활성 DB — 1분 격자 일부(2분 간격) + 사전. 샤딩 단위 테스트용."""
        if path.exists():
            path.unlink()
        c = sqlite3.connect(str(path))
        c.executescript(SHX.SHARD_SCHEMA)
        c.executemany("insert into pg_markets(id,market) values(?,?)",
                      [(i + 1, f"KRW-T{i + 1}") for i in range(markets)])
        c.execute("insert into pg_windows(id,name) values(1,'dev')")
        t0 = int(_dt.datetime(2026, 11, 9, 0, 0, tzinfo=SG.KST).timestamp())
        rows = []
        for d in range(days):
            for m in range(1, markets + 1):
                for i in range(rows_per_day):
                    rows.append((m, t0 + d * 86400 + i * 120, 100.0 + i * 0.01, 100.0,
                                 0, 0, 0, 0, 60, 1e6, 1e7, 0.01, 0.02, 1.5, 1.4,
                                 1 if i % 50 == 0 else 0, None, 0, 0,
                                 -0.2 if i % 50 == 0 else None, 1))
        c.executemany("insert into pg_panel(market_id," + SHX.ROW_COLS + ",window_id) values("
                      + ",".join(["?"] * 21) + ")", rows)
        c.commit()
        c.close()
        return t0

    sgu = SHX.open_panel(readonly=True)          # S 섹션 전용 통합 리더
    # S1 실제 샤드 무결성·내용해시
    sver = SHX.verify_all()
    chk("S1 샤드 무결성·해시 일치(파일크기=page_count·quick_check·행수·내용해시·구간 내 포함)",
        sver["all_ok"], {k: sver[k] for k in ("n_shards", "shard_rows", "union_rows", "active_rows")})
    # S2 중첩·중복 없음 + 통합 폐합
    dq = sgu.execute("select count(*) from panel_view_all").fetchone()[0]
    dq2 = sgu.execute("select count(distinct market||'|'||minute_ts) from panel_view_all").fetchone()[0]
    expect = sver["shard_rows"] + (sver["active_rows"] - sver["active_rows_in_archived_ranges"])
    chk("S2 샤드 시간구간 중첩 없음 · 통합 리더 행수 = 샤드 + 활성(구간 밖) · 키 중복 0",
        sver["ranges_disjoint"] and dq == dq2 == expect and sver["union_rows"] == expect,
        f"ranges_disjoint={sver['ranges_disjoint']} union={dq} keys={dq2} expect={expect}")
    # S3 통합 폐합 vs 마켓 통계(전체 패널 기술값) — 창별·전체
    gsum = sgu.execute("select coalesce(sum(grid_minutes),0) from sparse_grid_market_stats").fetchone()[0]
    chk("S3 통합 패널 행수 == 마켓 통계 grid_minutes 합(창별)", dq == int(gsum),
        f"union={dq} stats_grid={gsum}")
    # S4 중단/재개 — 무손실·무중복 (합성 DB)
    if tmpd.exists():
        shutil.rmtree(tmpd)
    tmpd.mkdir(parents=True)
    t0 = _make_synth(tmpd / "active.db", days=2, markets=3, rows_per_day=300)
    d_first = SHX.day_bounds(SHX.kst_day(t0))
    interrupted = None
    try:
        SHX.build_shard(d_first[0], d_first[1], active=tmpd / "active.db",
                        shard_dir=tmpd / "shards", verbose=False, fail_after=1)
    except RuntimeError as e:
        interrupted = str(e)
    # 재개 전 상태: building 파일 + 부분 진행
    bfiles = list((tmpd / "shards").glob("*.building.db"))
    prog_before = 0
    if bfiles:
        cb = sqlite3.connect(f"file:{bfiles[0]}?mode=ro", uri=True)
        prog_before = cb.execute("select count(*) from shard_progress").fetchone()[0]
        cb.close()
    resumed = SHX.build_shard(d_first[0], d_first[1], active=tmpd / "active.db",
                              shard_dir=tmpd / "shards", verbose=False)
    # 깨끗한 실행과 비교
    shutil.copy(tmpd / "active.db", tmpd / "active2.db")
    clean = SHX.build_shard(d_first[0], d_first[1], active=tmpd / "active2.db",
                            shard_dir=tmpd / "shards2", verbose=False)
    cr = sqlite3.connect(f"file:{resumed['path']}?mode=ro", uri=True)
    n_rows, n_keys = cr.execute("select count(*), count(distinct market_id||'|'||minute_ts)"
                                " from pg_panel").fetchone()
    cr.close()
    chk("S4 중단/재개: 재개 결과 == 깨끗한 실행(행·해시) · 중복 0 · 손실 0",
        interrupted is not None and prog_before in (1, 2) and resumed["status"] == "verified"
        and clean["status"] == "verified" and resumed["content_hash"] == clean["content_hash"]
        and resumed["rows"] == clean["rows"] == n_rows == n_keys,
        f"interrupted={bool(interrupted)} progress_before={prog_before} resumed={resumed['status']} "
        f"rows={resumed['rows']}/{clean['rows']}/{n_rows} keys={n_keys}")
    # S5 해시 불일치 → 카탈로그 등록 금지·원본 보존(실패 시 삭제 금지)
    bad_db = tmpd / "bad.db"
    _make_synth(bad_db, days=1, markets=2, rows_per_day=120)
    t0b = int(_dt.datetime(2026, 11, 9, 0, 0, tzinfo=SG.KST).timestamp())
    db_ = SHX.day_bounds(SHX.kst_day(t0b))
    shutil.copy(bad_db, tmpd / "bad2.db")
    try:
        SHX.build_shard(db_[0], db_[1], active=tmpd / "bad2.db", shard_dir=tmpd / "shards_bad",
                        verbose=False, fail_after=1)
    except RuntimeError:
        pass
    bf = list((tmpd / "shards_bad").glob("*.building.db"))[0]
    tam = sqlite3.connect(str(bf))
    # 샤드 한 행을 몰래 바꿔 해시 검증이 잡아내는지 본다(WITHOUT ROWID 라 PK 로 지정).
    tam.execute("update pg_panel set turnover_60m=999.0 where market_id=1"
                " and minute_ts=(select min(minute_ts) from pg_panel where market_id=1)")
    tam.commit()
    tam.close()
    before_rows = sqlite3.connect(f"file:{tmpd / 'bad2.db'}?mode=ro", uri=True) \
        .execute("select count(*) from pg_panel").fetchone()[0]
    failed = SHX.build_shard(db_[0], db_[1], active=tmpd / "bad2.db", shard_dir=tmpd / "shards_bad",
                             verbose=False)
    cb = sqlite3.connect(f"file:{tmpd / 'bad2.db'}?mode=ro", uri=True)
    n_cat = cb.execute("select count(*) from shard_catalog").fetchone()[0]
    after_rows = cb.execute("select count(*) from pg_panel").fetchone()[0]
    cb.close()
    chk("S5 아카이브 실패(해시 불일치) → 카탈로그 미등록·원본 무삭제·샤드 미확정",
        failed["status"] == "failed" and n_cat == 0 and after_rows == before_rows
        and not [p for p in (tmpd / "shards_bad").glob("*.db") if ".building." not in p.name],
        f"status={failed.get('status')} catalog={n_cat} rows {before_rows}->{after_rows} "
        f"mismatch={failed.get('n_mismatch')}")
    # S6 프루닝은 검증된 샤드만·프루닝 후 통합 뷰 불변·복원 왕복
    fake = SHX.prune_range(db_[0], db_[1], "no_such_shard", active=tmpd / "bad2.db")
    okc = (not fake["pruned"])
    c6 = SHX.open_panel(active=tmpd / "active.db", shard_dir=tmpd / "shards")
    n_before = c6.execute("select count(*) from panel_all").fetchone()[0]
    active_before = c6.execute("select count(*) from main.pg_panel").fetchone()[0]
    c6.close()
    pr = SHX.prune_range(d_first[0], d_first[1], resumed["shard"], active=tmpd / "active.db")
    c6 = SHX.open_panel(active=tmpd / "active.db", shard_dir=tmpd / "shards")
    n_after = c6.execute("select count(*) from panel_all").fetchone()[0]
    active_after = c6.execute("select count(*) from main.pg_panel").fetchone()[0]
    c6.close()
    rs = SHX.restore(resumed["shard"], active=tmpd / "active.db")
    c6 = SHX.open_panel(active=tmpd / "active.db", shard_dir=tmpd / "shards")
    n_restored = c6.execute("select count(*) from panel_all").fetchone()[0]
    c6.close()
    chk("S6 프루닝 가드(미검증 거부) · 프루닝 후 통합 행수 불변 · 복원 왕복(해시 일치)",
        okc and pr["pruned"] and n_before == n_after
        and active_after == active_before - pr["rows_deleted"] and pr["rows_deleted"] == resumed["rows"]
        and rs["restored"] and rs["hash_match"] and n_restored == n_before,
        f"fake_prune_refused={not fake['pruned']} union {n_before}->{n_after} "
        f"active {active_before}->{active_after} deleted={pr.get('rows_deleted')} "
        f"restore={rs['restored']}/{rs['hash_match']}")
    # S7 용량 감시(파일+WAL) · 상한 여유
    cap = SHX.capacity()
    shard_sizes = [p.stat().st_size for p in SHX.SHARD_DIR.glob("*.db")] if SHX.SHARD_DIR.exists() else []
    chk("S7 용량 감시: page_count×page_size == 파일 · WAL 합산 · 모든 샤드 < 512MiB · 여유 계산",
        cap["pages_match_file"] and cap["used_bytes"] == cap["file_bytes"] + cap["wal_bytes"]
        and all(x < SHX.FILE_LIMIT for x in shard_sizes)
        and cap["headroom_bytes"] == SHX.FILE_LIMIT - cap["used_bytes"],
        f"db={cap['file_bytes']} wal={cap['wal_bytes']} ratio={cap['used_ratio']} "
        f"max_shard={max(shard_sizes) if shard_sizes else 0}")
    # S8 장기 재현성: MANIFEST 해시 == 재계산 해시
    man = SHX.write_manifest()
    man_ok = all(any(s["content_hash"] == v["hash"] and s["shard"] == v["shard"]
                     for s in man["shards"]) for v in sver["shards"])
    chk("S8 MANIFEST: 샤드별 내용해시·범위·스키마/특징버전 기록 · 재계산 해시와 일치",
        man_ok and man["schema_ver"] == SHX.SCHEMA_VER and len(man["shards"]) == sver["n_shards"],
        f"manifest_shards={len(man['shards'])} verified={sver['n_shards']}")
    sgu.close()
    if tmpd.exists():
        shutil.rmtree(tmpd)

    ok_all = all(x["ok"] for x in checks)
    doc = dict(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               pass_all=ok_all, n_pass=sum(1 for x in checks if x["ok"]), n_total=len(checks),
               checks=checks)
    Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
    for x in checks:
        print(("  PASS " if x["ok"] else "  FAIL ") + x["check"] + ("" if x["ok"] else f"  [{x['detail']}]"))
    print(f"\n요약: {doc['n_pass']}/{doc['n_total']} PASS → {'PASS' if ok_all else 'FAIL'}")
    print(f"saved {a.json}")
    return 0 if ok_all else 2


if __name__ == "__main__":
    raise SystemExit(main())
