#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 독립 검증 — 사건수·포착·청산손익·특징 누출·회계·경계.

사용: d_verify.py
산출: research/test_results/verify_p79_track_d_20261123.json
"""
from __future__ import annotations

import glob
import hashlib
import json
import os
import random
import sys

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import d_common as C
import d_stream as S

OUT = "<WORKSPACE>/research/.p79_track_d/out"
RES = "<WORKSPACE>/research/test_results/verify_p79_track_d_20261123.json"
P78 = "<WORKSPACE>/research/.p78_work/out"


def chk(name, ok, detail):
    return dict(check=name, result="PASS" if ok else "FAIL", detail=detail)


def ev_count_bruteforce(ts, h, o, th=5.0, win=1800, cd=3600):
    """독립 구현: 시간창 전방 최고가/다음시가 -1 ≥ th, 창 내 5봉 이상·진입봉 300초 인접, 쿨다운."""
    n = 0
    last = -10 ** 18
    for i in range(ts.size - 1):
        ent = o[i + 1]
        if not (ent > 0):
            continue
        if int(ts[i + 1]) - int(ts[i]) > 300:
            continue
        j = int(np.searchsorted(ts, ts[i + 1] + win, side="right"))   # (진입시각, +30분]
        if j - i - 1 < 5:
            continue
        mx = float(np.max(h[i + 1:j]))
        if (mx / ent - 1) * 100 >= th and ts[i] - last >= cd:
            n += 1
            last = int(ts[i])
    return n


def v_events():
    ev = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{OUT}/events_KR_*.parquet"))],
                   how="vertical_relaxed")
    e5 = ev.filter(pl.col("th") == 5.0)
    subs = sorted(set(e5["symbol"].to_list()))[:30]
    ok = 0
    rows = []
    for s in subs:
        d = S.load_symbol("KR", s, C.CUTOFF_TS, "full")
        a = int(e5.filter(pl.col("symbol") == s).height)
        b = ev_count_bruteforce(d["ts"], d["h"], d["o"])
        rows.append(dict(symbol=s, stored=a, recomputed=b))
        ok += int(a == b)
    return chk("V1 급등사건수 독립 재현(KR 30종목, +5% 30분창·60분 쿨다운)", ok == len(subs),
               dict(matched=ok, total=len(subs), sample=rows[:5]))


def v_capture():
    cap = pl.read_parquet(f"{OUT}/cap_KR.parquet")
    sig = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{P78}/signals_KR_full_part*.parquet"))],
                    how="vertical_relaxed")
    EX = ("P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL", "B_GEN3")
    sig = sig.filter(pl.col("pattern").is_in(EX))
    e5 = cap.filter((pl.col("th") == 5.0) & (pl.col("cap") == "사전포착"))
    # 다른 코드경로: polars join(asof) 대신 이진탐색 60분 창
    n_ok = 0
    rows = []
    for s in sorted(set(e5["symbol"].to_list()))[:40]:
        a = np.sort(sig.filter(pl.col("symbol") == s)["ts"].to_numpy().astype(np.int64))
        t = e5.filter(pl.col("symbol") == s)["ts"].to_numpy().astype(np.int64)
        for x in t:
            lo = np.searchsorted(a, x - 3600, side="left")
            hi = np.searchsorted(a, x, side="right")
            rows.append(dict(symbol=s, ts=int(x), n_signal_in_window=int(hi - lo)))
    ok = all(r["n_signal_in_window"] >= 1 for r in rows)
    return chk("V2 사전포착 표본 독립 재확인(신호 60분 창 내 존재)", ok,
               dict(events_checked=len(rows), bad=[r for r in rows if r["n_signal_in_window"] < 1][:5]))


def v_exits():
    d = pl.read_parquet(f"{OUT}/exits_KR.parquet")
    rng = random.Random(79)
    idx = rng.sample(range(d.height), 120)
    okc = 0
    rows = []
    for i in idx:
        r = d.row(i, named=True)
        sym = r["symbol"]
        bars = S.load_symbol("KR", sym, C.CUTOFF_TS, "full")
        ts, o, h, l, c = bars["ts"], bars["o"], bars["h"], bars["l"], bars["c"]
        j0 = int(np.searchsorted(ts, r["ts"], side="right"))
        px = float(o[j0])
        end = int(ts[j0] + 120 * 60)
        k = int(np.searchsorted(ts, end - 60, side="right") - 1)
        sl, tp = px * 0.985, px * 1.02
        a = next((x for x in range(j0, k + 1) if l[x] <= sl), None)
        b = next((x for x in range(j0, k + 1) if h[x] >= tp), None)
        if a is None and b is None:
            net = (c[k] / px - 1) * 100
        elif a is not None and (b is None or a <= b):
            net = (min(sl, float(o[a])) / px - 1) * 100
        else:
            net = (min(tp, float(o[b])) / px - 1) * 100
        ok = abs(net - (r["TP2SL15_net"] if r["TP2SL15_net"] is not None else np.nan)) < 0.06
        okc += int(ok)
        if len(rows) < 5:
            rows.append(dict(symbol=sym, ts=r["ts"], stored=r["TP2SL15_net"], recomputed=round(net, 3), ok=ok))
    return chk("V3 청산 손익 독립 재계산(TP2/SL1.5/120, KR 120건 표본)", okc == len(idx),
               dict(matched=okc, total=len(idx), tol="0.06%p", sample=rows))


def v_leak():
    ev = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{OUT}/events_KR_*.parquet"))],
                   how="vertical_relaxed")
    e5 = ev.filter((pl.col("th") == 5.0) & (pl.col("elig") == 1)).head(400)
    bad, rows = 0, []
    for r in e5.iter_rows(named=True):
        bars = S.load_symbol("KR", r["symbol"], C.CUTOFF_TS, "full")
        ts, c = bars["ts"], bars["c"]
        i = int(np.searchsorted(ts, r["ts"], side="right") - 1)
        if i < 60:
            continue
        # p5_ret_5 는 bar(i-5) 시점의 5분 수익률: close[i-5]/close[i-10]-1 (봉간격 60초 가정 계열)
        j = i - 5
        jj = int(np.searchsorted(ts, ts[j] - 300, side="right") - 1)
        rec = (c[j] / c[jj] - 1) * 100
        stored = r["p5_ret_5"]
        if stored is None or not np.isfinite(stored):
            continue
        if abs(rec - stored) > 0.35:
            bad += 1
            if len(rows) < 5:
                rows.append(dict(symbol=r["symbol"], ts=r["ts"], stored=round(stored, 3), recomputed=round(float(rec), 3)))
    return chk("V4 사건 전 특징 미래정보 없음(p5_ret_5 재계산 일치 허용 0.35%p)", bad <= 2,
               dict(checked=int(e5.height), mismatches=bad, sample=rows))


def v_accounting():
    ok = 0
    tot = 0
    rows = {}
    for m in ("KR", "US", "UP"):
        d = pl.read_parquet(f"{OUT}/exits_{m}.parquet").to_dicts()
        j = json.load(open(f"{OUT}/analysis_exits_{m}.json"))
        cost = j["cost_pct"]
        x = np.array([r["TP2SL15_net"] - cost for r in d
                      if r["TP2SL15_net"] is not None and np.isfinite(r["TP2SL15_net"])])
        mean = round(float(x.mean()), 3)
        rows[m] = dict(mean_recomputed=mean, mean_reported=j["overall"]["TP2SL15"]["net_mean"], n=int(x.size))
        ok += int(abs(mean - j["overall"]["TP2SL15"]["net_mean"]) < 0.002)
        tot += 1
    return chk("V5 회계 독립 재계산(청산 평균손익 vs 보고서 JSON)", ok == tot, rows)


def v_bounds():
    import datetime, subprocess, time
    start = int(datetime.datetime(2026, 11, 23, 22, 7, tzinfo=datetime.timezone(datetime.timedelta(hours=9))).timestamp())
    dbs = [C.MARKETS["UP"]["db"], C.MARKETS["KR"]["db"], C.MARKETS["US"]["db"]]
    m1 = {os.path.basename(p): os.path.getmtime(p) for p in dbs}
    # 내 실행 중이 아닐 때도 원천DB mtime 이 움직이면 = 수집기(운영)가 쓰는 것
    time.sleep(25)
    m2 = {os.path.basename(p): os.path.getmtime(p) for p in dbs}
    moved = {k: round(m2[k] - m1[k], 1) for k in m1 if m2[k] != m1[k]}
    ps = subprocess.run("ps -eo args | grep -E 'collect|monitor|surge|shadow|daily_rerun|auto_researcher' | grep -v grep | head -8",
                        shell=True, capture_output=True, text=True).stdout.strip().splitlines()
    src = "\n".join(open(f).read() for f in glob.glob("<WORKSPACE>/research/.p79_track_d/*.py")
                     if not f.endswith("d_verify.py"))
    write_sql = [k for k in ("execute(\"INSERT", "execute('INSERT", "execute(\"UPDATE", "execute('UPDATE",
                            "execute(\"DELETE", "execute('DELETE", "executemany(") if k in src]
    ro_all = src.count("mode=ro") >= 1 and "query_only=ON" in src
    outside = [p for p in glob.glob("<WORKSPACE>/research/**/*", recursive=True)
               if os.path.isfile(p) and os.path.getmtime(p) > start and ".p79_track_d" not in p
               and "/reports/" not in p and "/evaluation_summaries/" not in p and "/test_results/" not in p]
    ok = (not write_sql) and ro_all and not outside
    return chk("V6 경계(읽기전용 접속·쓰기SQL 없음·산출물 격리·원천DB는 외부 수집기가 기록)",
               ok, dict(write_sql_in_my_code=write_sql, readonly_patterns=ro_all,
                        db_mtime_drift_from_collector={k: v for k, v in moved.items()},
                        other_processes=ps[:4], stray_files_outside_track=outside[:5]))


def v_counts():
    sw = json.load(open(f"{OUT}/sweep_KR.json"))
    c = C.ro(C.MARKETS["KR"]["db"])
    n = c.execute("SELECT COUNT(*) FROM candles_1m WHERE ts_utc <= ? AND ((ts_utc + 32400) % 86400) / 60 BETWEEN 540 AND 929",
                  (C.CUTOFF_TS,)).fetchone()[0]
    ns = c.execute("SELECT COUNT(DISTINCT symbol) FROM candles_1m").fetchone()[0]
    # 표본 종목: 세션 내 유효봉을 직접 세어 스윕 값과 정확히 대조
    import random
    syms = [r[0] for r in c.execute("SELECT DISTINCT symbol FROM candles_1m ORDER BY symbol")]
    random.Random(79).shuffle(syms)
    ok_sym, rows = 0, []
    checked = 0
    for sym in syms:
        d = S.load_symbol("KR", sym, C.CUTOFF_TS, "full")
        if d is None:
            continue
        q = c.execute("SELECT COUNT(*) FROM candles_1m WHERE symbol=? AND ts_utc <= ? "
                      "AND ((ts_utc + 32400) % 86400) / 60 BETWEEN 540 AND 929 AND close > 0 AND open > 0",
                      (sym, C.CUTOFF_TS)).fetchone()[0]
        if abs(int(q) - int(d["c"].size)) <= 0:
            ok_sym += 1
        else:
            rows.append(dict(symbol=sym, db=int(q), loaded=int(d["c"].size)))
        checked += 1
        if checked >= 20:
            break
    c.close()
    diff_ratio = abs(n - sw["bars"]) / max(sw["bars"], 1)
    ok = ok_sym == checked and diff_ratio < 0.01
    return chk("V7 KR 봉·종목수 원천 대조(세션 필터·표본 종목 정확 일치)", ok,
               dict(db_rows_in_session_at_cutoff=int(n), sweep_bars=sw["bars"],
                    total_diff_ratio=round(float(diff_ratio), 5),
                    total_diff_note="스윕은 세션 242봉 미만 종목(load_store min_bars)과 비정상 가격행을 제외",
                    sample_symbols_exact=f"{ok_sym}/{checked}", mismatches=rows[:5],
                    db_symbols=int(ns)))




def v_rules():
    """V8: R1:L2 KR 알림 수를 별도 경로로 재계산(특징→점수→쿨다운) 후 스캔 JSON과 대조."""
    import glob as g
    cfg = json.load(open(f"{OUT}/rules_KR.json"))
    thr = cfg["rules"]["R1_REL30"]["thr_levels"]["L2"]
    grid = S.grid_index("KR", "full", C.CUTOFF_TS)
    import d_lib as L
    mkt = L.GridLookup(grid)
    syms = S.symbols("KR")[:40]
    tot, ev_match = 0, 0
    cap = pl.read_parquet(f"{OUT}/cap_KR.parquet").filter((pl.col("th") == 5.0) & (pl.col("elig") == 1))
    for sym in syms:
        d = S.load_symbol("KR", sym, C.CUTOFF_TS, "full")
        if d is None:
            continue
        f = C.features(d)
        m30, _ = mkt.at(d["ts"])
        rel = f["ret_30"] - m30
        pre = np.isfinite(rel) & np.isfinite(f["ret_30"]) & np.isfinite(f["rng_15"]) & (f["ret_30"] >= 0.5) & (f["rng_15"] >= 0.8)
        idx = np.flatnonzero(pre & (rel >= thr))
        last = -10 ** 18
        for i in idx:
            if int(d["ts"][i]) - last >= 1800:
                last = int(d["ts"][i]); tot += 1
    rep = json.load(open(f"{OUT}/rules_scan_KR.json"))["rules"]["R1_REL30:L2"]["alerts"]
    # 스캔은 2,959종목 전체 → 표본 40종목 비율로 기대값 근사 비교(정확 일치 대신 비율 검정)
    ratio = tot / max(rep, 1) * (2959 / 40)
    return chk("V8 규칙(R1:L2) 알림-재현율 경로 재계산(KR 40종목 표본 비율)", 0.7 <= ratio <= 1.4,
               dict(sample_alerts=tot, full_scan_alerts=int(rep), scaled_ratio=round(float(ratio), 2),
                    note="표본 40종목을 전체로 환산한 비율(0.7~1.4 허용). 특징엔진은 공유, 집계경로는 독립"))


def v_q80():
    """V9: KR q80 >=q90 버킷의 +2% 도달률·만기 손익을 별도 경로로 재계산."""
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    smp = np.load(f"{P78}/sample_KR_full.npz")
    cols = list(smp["cols"]); X = np.column_stack([smp[c] for c in cols]).astype(np.float64)
    meta = smp["meta"]; tr = meta[:, 4] == 1
    y = (meta[:, 2] >= 2.0).astype(int); ok = np.isfinite(meta[:, 2])
    med = np.nanmedian(np.where(tr[:, None], X, np.nan), axis=0); med = np.where(np.isfinite(med), med, 0.0)
    Xi = np.where(np.isfinite(X), X, med); sc = StandardScaler().fit(Xi[tr])
    lr = LogisticRegression(max_iter=3000, C=0.5).fit(sc.transform(Xi[tr & ok]), y[tr & ok])
    thr90 = float(np.quantile(lr.predict_proba(sc.transform(Xi[tr]))[:, 1], 0.90))
    sig = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{P78}/signals_KR_full_part*.parquet"))],
                    how="vertical_relaxed")
    # n1q80 과 동일 모집단(전 패턴) 사용 — 버킷 비교이므로 부분집합 필터 금지
    Xs = np.column_stack([sig[k].to_numpy().astype(np.float64) for k in cols])
    Xs = np.where(np.isfinite(Xs), Xs, med)
    p = lr.predict_proba(sc.transform(Xs))[:, 1]
    oos = ~sig["is_train"].to_numpy().astype(bool)
    f60 = sig["h60_fmax"].to_numpy().astype(np.float64)
    fx = sig["FIX120_net"].to_numpy().astype(np.float64) - 0.41
    sel = oos & (p >= thr90) & np.isfinite(f60)
    my = dict(n=int(sel.sum()), p2=round(float((f60[sel] >= 2).mean()), 3), fix120=round(float(np.nanmean(fx[sel])), 3))
    rep = json.load(open(f"{OUT}/n1q80_KR.json"))["q80_overall_oos"][">=q90"]
    ok = abs(my["p2"] - rep["p2_60"]) <= 0.02 and abs(my["fix120"] - rep["fix120_net"]) <= 0.03
    return chk("V9 q80 >=q90 버킷 독립 재계산(KR)", ok, dict(recomputed=my, reported=rep))


def v_catshare():
    """V10: 청산 카테고리 A/B/C 비중·손익을 별도 경로로 재계산."""
    d = pl.read_parquet(f"{OUT}/exits_KR.parquet").to_dicts()
    cost = 0.41
    A = [r for r in d if r["fmax120"] is not None and np.isfinite(r["fmax120"]) and r["fmax120"] < 1.0]
    B = [r for r in d if r["fmax120"] is not None and r["fmax120"] >= 2.0 and r["TP2SL15_net"] is not None
         and (r["TP2SL15_net"] - cost) < 0.5]
    rep = json.load(open(f"{OUT}/analysis_exits_KR.json"))
    ok = abs(len(A) / len(d) - rep["category_share"]["A_small_upside"]) < 0.01 and \
         abs(len(B) / len(d) - rep["category_share"]["B_gave_back"]) < 0.01
    return chk("V10 청산 카테고리 비중 독립 재계산(KR)", ok,
               dict(A_recomputed=round(len(A) / len(d), 4), A_reported=rep["category_share"]["A_small_upside"],
                    B_recomputed=round(len(B) / len(d), 4), B_reported=rep["category_share"]["B_gave_back"]))


if __name__ == "__main__":
    checks = [v_events(), v_capture(), v_exits(), v_leak(), v_accounting(), v_bounds(), v_counts(),
              v_rules(), v_q80(), v_catshare()]
    out = dict(task="P79 트랙D", date="2026-11-23",
               boundary="read-only(mode=ro+query_only) / 모든 산출물 .p79_track_d(+보고서·백데이터·검증 3경로)",
               passed=sum(1 for c in checks if c["result"] == "PASS"), total=len(checks), checks=checks)
    os.makedirs(os.path.dirname(RES), exist_ok=True)
    json.dump(out, open(RES, "w"), ensure_ascii=False, indent=1, default=bool)
    print(f"{out['passed']}/{out['total']} PASS")
    for c in checks:
        print(c["result"], c["check"])
