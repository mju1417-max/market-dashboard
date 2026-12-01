#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P84 트랙C 2 — 영수증(receipt) 기반 A/B 재생 (지시 4-2~4-5항).

무엇이 다른가
  제83차 A/B는 '데이터 컷오프 가정'(300초/60초)만 바꿨고, 그 가정이 **실제로 실현 가능한지**는
  별도 지표로만 봤다. 이번 재생은 **의사결정 시각 D에 실제로 수신(received_at)해 둔 봉만** 써서
  신호를 만들고, 같은 예산·같은 순차 선정 규칙으로 두 팔을 비교한다.

팔(arms)
  R  = 실제 수신 기준 (received_at <= D 인 봉만 사용, 전 60분 수신봉 30개 이상)
  S  = 수신 즉시 가정 (봉 종료 +60초 도착 가정, D-60 이전 봉 사용)            ← '수신 시각 개선' 실험
  P  = 현행 스캔 가정 (D-300 이전 봉 사용, 사후 완전 데이터)                   ← 현 구현의 가정
  RW = 실제 수신 기준 + 평가 대상 확대 (전 60분 수신봉 10개 이상이면 평가)     ← '같은 자료로 대상 확대' 실험

비교(사전 고정)
  실험1: R vs S   — 수신 지연을 즉시로 개선하면 성과가 달라지는가
  실험2: R vs RW  — 같은 수신 자료로 평가 대상을 넓히면 성과가 달라지는가
  참고 : P vs R   — 현행 가정과 실제 수신의 격차

공통(양 팔 동일)
  결정 격자 5분, GEN3 동결 규칙(pos_day<=0.15, ret60<=-1.5%, tv60>=1천만, close>=10),
  채널 예산 15건/일(사전 고정) + 순차 선정(tv60 내림차순, 종목명 타이브레이크),
  3슬롯·종목 30분 쿨다운·120분 보유·왕복 0.20%, 체결 = 결정 이후 첫 봉 시가(유효 300초, 갭>2% 미체결).
  실제 발송 0건(가상 발송만). 체결·청산 가격은 **사후 복원가**(BAR_MOCK)임을 명시한다.

경계
  운영 DB는 `mode=ro`. 원장·예약·전략 변경 0. 외부 발송 0.
  READ-ONLY 입력: upbit_1m.db / kr_1m.db / us_1m.db + bar_receipts

재현
  <WORKSPACE>/.venv_research/bin/python research/.p84_track_c/p84c_ab_receipt.py
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import resource
import sqlite3
import sys
import time
from datetime import datetime, timezone, timedelta

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
RESEARCH = os.path.dirname(HERE)
WS = os.path.dirname(RESEARCH)
OUT = os.path.join(HERE, "artifacts", "ab_receipt_v1.json")
KST = timezone(timedelta(hours=9))

SA = os.path.join(WS, "scheduled-actions")
DBS = {
    "UP": os.path.join(SA, "📈-업비트-모의투자-분석", "state", "upbit_1m.db"),
    "KR": os.path.join(SA, "🇰🇷-한국주식-패턴-분석", "state", "kr_1m.db"),
    "US": os.path.join(SA, "🇺🇸-미국주식-패턴-분석", "state", "us_1m.db"),
}

# ── 사전 고정 상수(prereg_ab_receipt_v1.json 과 1:1) ─────────────────────────
CFG = dict(
    grid_sec=300,                 # 결정 격자 5분
    rule=dict(pos_max=0.15, ret60_max=-1.5, turn_min=1e7, px_min=10.0),
    lag_r=0, lag_s=60, lag_p=300,  # R은 received_at 기준(0), S/P는 시각 컷오프
    min_pre_bars=30, min_pre_bars_wide=10,
    stale_max_sec=1800,           # 신호봉이 결정보다 30분 넘게 오래되면 평가 불가
    day_budget=15,                 # 일일 알림(가상 발송) 예산 — 양 팔 동일
    slots=3, cooldown_sec=1800, hold_sec=7200, validity_sec=300,
    cost_pct=0.20, gap_limit_pct=2.0,
    arms=["R", "S", "P", "RW"],
)


def sha256(path, limit_mb=None):
    h = hashlib.sha256()
    n = 0
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
            n += len(chunk)
            if limit_mb and n > limit_mb * (1 << 20):
                break
    return h.hexdigest()


def rss():
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)


def kst_day(ts):
    return int((ts + 9 * 3600) // 86400)


def ro(db):
    return sqlite3.connect("file:%s?mode=ro" % db, uri=True)


# ───────────────────────────────────────────────────────────────── 킬로드
def load_up_symbol(con, market, lo_ts, hi_ts):
    cur = con.execute(
        "SELECT ts_utc, open, high, low, close, volume, trade_price FROM ("
        " SELECT CAST(strftime('%s', ts_utc) AS INTEGER) AS ts_utc, open, high, low, close, volume, trade_price"
        " FROM candles_1m WHERE market=? ORDER BY ts_utc) WHERE ts_utc>=? AND ts_utc<=?",
        (market, lo_ts, hi_ts))
    rows = cur.fetchall()
    if len(rows) < 200:
        return None
    a = np.array(rows, dtype=np.float64)
    ts = a[:, 0].astype(np.int64)
    o, h, l, c, vol, tv = a[:, 1], a[:, 2], a[:, 3], a[:, 4], a[:, 5], a[:, 6]
    rc = con.execute("SELECT bar_ts, received_at FROM bar_receipts WHERE market=?", (market,)).fetchall()
    recv = np.full(ts.shape, np.inf)
    if rc:
        r = np.array(rc, dtype=np.float64)
        pos = np.searchsorted(ts, r[:, 0].astype(np.int64))
        ok = (pos < len(ts)) & (ts[np.clip(pos, 0, len(ts) - 1)] == r[:, 0].astype(np.int64))
        recv[pos[ok]] = r[ok, 1]
    return dict(symbol=market, ts=ts, o=o, h=h, l=l, c=c, vol=vol, tv=tv, recv=recv)


def load_market_receipt_bars(con, lo_ts, hi_ts):
    """KR/US — 영수증 커버리지 측정용(종목별 봉 + 영수증). ts_utc 가 TEXT/INTEGER 둘 다 올 수 있다."""
    cur = con.execute("SELECT symbol, ts_utc, close FROM candles_1m ORDER BY symbol, ts_utc")
    rec = {}
    for s, ts, cl in cur:
        if isinstance(ts, str):
            if len(ts) <= 10:
                continue
            try:
                ts = int(datetime.strptime(ts[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
            except Exception:
                continue
        else:
            ts = int(ts)
        if ts < lo_ts - 7200 or ts > hi_ts + 7200:
            continue
        rec.setdefault(s, []).append((ts, cl))
    rc = con.execute("SELECT symbol, bar_ts, received_at FROM bar_receipts WHERE bar_ts BETWEEN ? AND ?",
                     (lo_ts, hi_ts)).fetchall()
    rmap = {}
    for s, bt, ra in rc:
        rmap.setdefault(s, {})[int(bt)] = int(ra)
    out = {}
    for s, arr in rec.items():
        a = np.array(arr, dtype=np.float64)
        out[s] = dict(ts=a[:, 0].astype(np.int64), close=a[:, 1], recv_map=rmap.get(s, {}))
    return out


# ─────────────────────────────────────────────────────────── 신호·체결 계산
def day_state(ts, h, l):
    """KST 일자별 누적 고/저(사후 완전 데이터 기준)."""
    d = (ts + 9 * 3600) // 86400
    hi = np.empty(len(ts))
    lo = np.empty(len(ts))
    seg = np.r_[0, np.flatnonzero(np.diff(d)) + 1, len(ts)]
    for a, b in zip(seg[:-1], seg[1:]):
        hi[a:b] = np.maximum.accumulate(h[a:b])
        run = np.inf
        for k in range(a, b):
            if 0 < l[k] < run:
                run = l[k]
            lo[k] = run
    return d, hi, lo


def evaluate_symbol(D, arm, cfg, arr, ctx):
    """결정 시각 D 에서 arm 의 가용 봉만으로 신호 여부를 판정한다."""
    ts = arr["ts"]
    iD = int(np.searchsorted(ts, D, side="right"))          # ts <= D 인 봉 수
    if iD <= 0:
        return None
    if arm == "R" or arm == "RW":
        # 최근 90분 창에서 received_at <= D 인 봉만
        a = max(0, iD - 90)
        idx = np.arange(a, iD)
        av = arr["recv"][idx] <= D
        if not av.any():
            return None
        j = int(idx[np.flatnonzero(av)[-1]])
        # 일자 누적 고/저: D 시점까지 수신한 봉으로만
        dh = ctx["r_hi"].get(kst_day(ts[j]))
        dl = ctx["r_lo"].get(kst_day(ts[j]))
        if dh is None or dl is None:
            return None
        h_i, l_i = dh, dl
    else:
        cutoff = D - (cfg["lag_s"] if arm == "S" else cfg["lag_p"])
        j = int(np.searchsorted(ts, cutoff, side="right")) - 1
        if j < 0:
            return None
        h_i, l_i = ctx["hi"][j], ctx["lo"][j]
    t_last = ts[j]
    if D - t_last > cfg["stale_max_sec"]:
        return None
    c_last = arr["c"][j]
    if c_last < cfg["rule"]["px_min"]:
        return None
    # 전 60분 창
    a0 = int(np.searchsorted(ts, t_last - 3600, side="right"))
    win = np.arange(a0, j + 1)
    if arm == "R" or arm == "RW":
        avw = arr["recv"][win] <= D
        win = win[avw]
    if len(win) < (cfg["min_pre_bars_wide"] if arm == "RW" else cfg["min_pre_bars"]):
        return None
    tv60 = float(arr["tv"][win].sum())
    # 60분 전 기준봉
    kb = int(np.searchsorted(ts, t_last - 3600, side="right")) - 1
    if kb < 0:
        return None
    if arm == "R" or arm == "RW":
        a1 = max(0, kb - 40)
        cand = np.arange(a1, kb + 1)
        m = arr["recv"][cand] <= D
        if not m.any():
            return None
        kb = int(cand[np.flatnonzero(m)[-1]])
    if kst_day(ts[kb]) != kst_day(t_last) or arr["c"][kb] <= 0:
        return None
    ret60 = (c_last / arr["c"][kb] - 1.0) * 100.0
    rng = h_i - l_i
    pos = (c_last - l_i) / rng if rng > 0 else np.nan
    sig = (np.isfinite(pos) and pos <= cfg["rule"]["pos_max"]
           and ret60 <= cfg["rule"]["ret60_max"] and tv60 >= cfg["rule"]["turn_min"])
    return dict(D=D, j=j, t_last=int(t_last), close=float(c_last), pos=float(pos),
                ret60=float(ret60), tv60=tv60, n_pre=int(len(win)), signal=bool(sig))


def simulate_fill(arr, D, t_last, close_sig, cfg):
    """결정 이후 첫 봉 시가 체결(사후 복원가, BAR_MOCK)."""
    ts = arr["ts"]
    j = int(np.searchsorted(ts, D, side="left"))
    n = len(ts)
    if j >= n:
        return dict(state="NO_BAR")
    if ts[j] > D + cfg["validity_sec"]:
        return dict(state="EXPIRED_NO_FILL")
    entry = float(arr["o"][j])
    if entry <= 0:
        return dict(state="NO_PRICE")
    if (entry / close_sig - 1.0) * 100.0 > cfg["gap_limit_pct"]:
        return dict(state="EXPIRED_PRICE")
    entry_ts = int(ts[j]); xt = entry_ts + cfg["hold_sec"]
    k = int(np.searchsorted(ts, xt, side="right")) - 1
    if k < j:
        return dict(state="NO_PRICE", entry_ts=entry_ts, entry=entry)
    if ts[k] < xt - 3600:
        return dict(state="NO_PRICE", entry_ts=entry_ts, entry=entry)
    exitp = float(arr["c"][k])
    net = (exitp / entry - 1.0) * 100.0 - cfg["cost_pct"]
    mfe = (float(arr["h"][j:k + 1].max()) / entry - 1.0) * 100.0
    return dict(state="CLOSED", entry_ts=entry_ts, entry=entry, exit_ts=int(ts[k]),
                exit_px=exitp, net_pct=net, mfe_pct=mfe)


def scan_symbol(arr, cfg):
    ts = arr["ts"]
    d, hi, lo = day_state(ts, arr["h"], arr["l"])
    ctx = dict(hi=hi, lo=lo, r_hi={}, r_lo={})
    grid = np.flatnonzero((ts % cfg["grid_sec"]) == 0)
    # R/RW 용: 수신 순서로 일자 고/저를 누적한다(시간 순 결정 격자와 함께 전진).
    order = np.argsort(arr["recv"], kind="stable")
    order = order[np.isfinite(arr["recv"][order])]
    oi = 0
    cands = {a: [] for a in cfg["arms"]}
    cov = {a: [] for a in cfg["arms"]}
    for gi in grid:
        D = int(ts[gi]) + 60
        while oi < len(order) and arr["recv"][order[oi]] <= D:
            k = int(order[oi])
            dd = kst_day(ts[k])
            if arr["h"][k] > 0:
                ctx["r_hi"][dd] = max(ctx["r_hi"].get(dd, -np.inf), float(arr["h"][k]))
            if arr["l"][k] > 0:
                ctx["r_lo"][dd] = min(ctx["r_lo"].get(dd, np.inf), float(arr["l"][k]))
            oi += 1
        for arm in cfg["arms"]:
            st = evaluate_symbol(D, arm, cfg, arr, ctx)
            if st is None:
                cov[arm].append(0)
                continue
            cov[arm].append(st["n_pre"])
            if st["signal"]:
                row = dict(arm=arm, symbol=arr["symbol"], decision_ts=D, signal_bar_ts=st["t_last"],
                           close_sig=st["close"], pos=st["pos"], ret60=st["ret60"],
                           tv60=st["tv60"], n_pre=st["n_pre"])
                row.update(simulate_fill(arr, D, st["t_last"], st["close"], cfg))
                cands[arm].append(row)
    return cands, cov


# ───────────────────────────────────────────────────────────── 전역 게이트
def apply_budget_and_gates(cands, cfg):
    """일일 예산(15) → 순차 선정 → 3슬롯·쿨다운. 양 팔 동일 규칙."""
    out = []
    by_day = {}
    for r in cands:
        by_day.setdefault(kst_day(r["decision_ts"]), []).append(r)
    for day in sorted(by_day):
        rows = sorted(by_day[day], key=lambda x: (x["decision_ts"], -x["tv60"], x["symbol"]))
        active = []
        last = {}
        sent = 0
        for r in rows:
            rec = dict(r)
            t = r["decision_ts"]
            active = [x for x in active if x[0] > t]
            if sent >= cfg["day_budget"]:
                rec["stage"] = "BUDGET_DROP"
            elif len(active) >= cfg["slots"]:
                rec["stage"] = "SLOT_DROP"
            elif r["symbol"] in last and r.get("entry_ts") is not None and r["entry_ts"] - last[r["symbol"]] < cfg["cooldown_sec"]:
                rec["stage"] = "COOLDOWN"
            else:
                rec["stage"] = "VIRTUAL_SENT"
                sent += 1
                if r.get("state") == "CLOSED":
                    active.append((r["exit_ts"], r["symbol"]))
                    last[r["symbol"]] = r["entry_ts"]
                elif r.get("entry_ts"):
                    active.append((r["entry_ts"] + 60, r["symbol"]))
                    last[r["symbol"]] = r["entry_ts"]
                else:
                    active.append((t + cfg["validity_sec"], r["symbol"]))
            out.append(rec)
    return out


def stage_summary(rows):
    st = {k: 0 for k in ("candidates", "budget_drop", "slot_drop", "cooldown", "virtual_send",
                         "real_send", "no_fill", "mock_fill", "closed", "no_price")}
    nets, fills = [], 0
    for r in rows:
        st["candidates"] += 1
        if r["stage"] == "BUDGET_DROP":
            st["budget_drop"] += 1
            continue
        if r["stage"] == "SLOT_DROP":
            st["slot_drop"] += 1
            continue
        if r["stage"] == "COOLDOWN":
            st["cooldown"] += 1
            continue
        st["virtual_send"] += 1
        if r.get("state") == "CLOSED":
            st["mock_fill"] += 1
            st["closed"] += 1
            nets.append(r["net_pct"])
        elif r.get("state") in ("EXPIRED_NO_FILL", "EXPIRED_PRICE"):
            st["no_fill"] += 1
        else:
            st["no_price"] += 1
    st["real_send"] = 0
    x = np.array(nets, float) if nets else np.array([])
    st["mean_net_pct"] = round(float(x.mean()), 4) if len(x) else None
    st["sum_net_pct"] = round(float(x.sum()), 4) if len(x) else None
    st["win_rate"] = round(float((x > 0).mean()), 4) if len(x) else None
    if len(x) > 2:
        se = float(x.std(ddof=1) / math.sqrt(len(x)))
        st["ci95_trade"] = [round(float(x.mean() - 1.96 * se), 4), round(float(x.mean() + 1.96 * se), 4)]
    else:
        st["ci95_trade"] = None
    return st


def daily_nets(rows):
    """(day, arm) → 그날 체결 평균 순손익. 쌍대 CI 의 기본 단위."""
    by = {}
    for r in rows:
        if r["stage"] == "VIRTUAL_SENT" and r.get("state") == "CLOSED":
            by.setdefault(kst_day(r["decision_ts"]), []).append(r["net_pct"])
    return {d: (float(np.mean(v)), len(v)) for d, v in by.items()}


def paired_ci(a, b):
    """같은 날짜 쌍대 차이 평균과 t-분포 95% CI (df = n-1)."""
    days = sorted(set(a) & set(b))
    if not days:
        return None
    diffs = [a[d][0] - b[d][0] for d in days]
    n = len(diffs)
    m = float(np.mean(diffs))
    if n < 2:
        return dict(days=n, mean_diff=None, ci95=None, pairs=[(d, a[d][0], b[d][0]) for d in days])
    sd = float(np.std(diffs, ddof=1))
    se = sd / math.sqrt(n)
    try:
        from scipy import stats
        tcrit = float(stats.t.ppf(0.975, n - 1))
    except Exception:
        tcrit = 2.571 if n == 6 else (2.365 if n == 7 else 1.96)
    return dict(days=n, mean_diff=round(m, 4),
                ci95=[round(m - tcrit * se, 4), round(m + tcrit * se, 4)], tcrit=round(tcrit, 4),
                pairs=[dict(day=str(d), a=round(a[d][0], 4), b=round(b[d][0], 4), n_a=a[d][1], n_b=b[d][1])
                       for d in days],
                days_note="KST 일자 기준 쌍대(같은 날짜만 짝지음)")


def coverage_stats(cov):
    out = {}
    for arm, vals in cov.items():
        v = np.array(vals, float)
        out[arm] = {
            "decisions": int(len(v)),
            "eval_ok_pct": round(float((v > 0).mean()) * 100, 2),
            "n_pre_median": float(np.median(v[v > 0])) if (v > 0).any() else 0,
            "ge30_pct": round(float((v >= 30).mean()) * 100, 2),
            "ge10_pct": round(float((v >= 10).mean()) * 100, 2),
        }
    return out


def kr_us_coverage(market, con, lo_ts, hi_ts, cfg, max_symbols=300, max_samples=300):
    """KR·US: 의사결정 시점에 실제로 수신해 둔 전 60분 봉 수(재생 가능 구간 측정).

    표본: 봉이 많은 종목 max_symbols개, 종목당 결정 격자 max_samples개(균등 간격).
    """
    data = load_market_receipt_bars(con, lo_ts, hi_ts)
    order = sorted(data.items(), key=lambda kv: -len(kv[1]["ts"]))[:max_symbols]
    counts = []
    n_sym = 0
    for sym, arr in order:
        ts = arr["ts"]; rm = arr["recv_map"]
        if len(ts) < 120 or not rm:
            continue
        n_sym += 1
        recv = np.array([rm.get(int(t), np.inf) for t in ts], float)
        grid = np.flatnonzero((ts % cfg["grid_sec"]) == 0)
        if len(grid) == 0:
            continue
        step = max(1, len(grid) // max_samples)
        for gi in grid[::step]:
            D = int(ts[gi]) + 60
            iD = int(np.searchsorted(ts, D, side="right"))
            a0 = int(np.searchsorted(ts, D - 3600, side="right"))
            if iD - a0 <= 0:
                continue
            w = recv[a0:iD]
            counts.append(int((w <= D).sum()))
    c = np.array(counts, float) if counts else np.array([0.0])
    return {"market": market, "symbols_with_receipts": n_sym, "sampled_decisions": int(len(c)),
            "median_pre60": float(np.median(c)),
            "ge30_pct": round(float((c >= 30).mean()) * 100, 2),
            "ge10_pct": round(float((c >= 10).mean()) * 100, 2),
            "receipt_rows_in_window": int(sum(len(a["recv_map"]) for a in data.values())),
            "sampling": "봉 많은 종목 %d개 × 종목당 결정 %d개 균등 표본" % (max_symbols, max_samples)}


def main():
    t0 = time.time()
    cfg = CFG
    prereg_path = os.path.join(HERE, "prereg_ab_receipt_v1.json")
    out = {"generated_at": datetime.now(KST).isoformat(),
           "directive": "research/directives/gpt_84th_directive_20261124.md §4-2~4-5",
           "prereg": "research/.p84_track_c/prereg_ab_receipt_v1.json",
           "prereg_sha256": sha256(prereg_path) if os.path.exists(prereg_path) else None,
           "script_sha256": sha256(os.path.abspath(__file__)),
           "constants": cfg, "markets": {}, "rss_mb_start": rss()}

    con = ro(DBS["UP"])
    lo = con.execute("SELECT min(bar_ts) FROM bar_receipts").fetchone()[0]
    hi = con.execute("SELECT max(bar_ts) FROM bar_receipts").fetchone()[0]
    first_rcpt = con.execute("SELECT min(received_at) FROM bar_receipts").fetchone()[0]
    out["window"] = {"lo_ts": int(lo), "hi_ts": int(hi),
                     "lo_kst": datetime.fromtimestamp(lo, KST).isoformat(),
                     "hi_kst": datetime.fromtimestamp(hi, KST).isoformat(),
                     "first_receipt_kst": datetime.fromtimestamp(first_rcpt, KST).isoformat(),
                     "bars_rows": con.execute("SELECT count(*) FROM candles_1m").fetchone()[0],
                     "receipt_rows": con.execute("SELECT count(*) FROM bar_receipts").fetchone()[0],
                     "symbols": con.execute("SELECT count(DISTINCT market) FROM candles_1m").fetchone()[0],
                     "db_sha256": sha256(DBS["UP"], limit_mb=64),
                     "db_sha256_note": "앞 64MB 지문(전체 해시는 시간·용량 제약)"}

    markets = [r[0] for r in con.execute(
        "SELECT market, count(*) n FROM candles_1m WHERE CAST(strftime('%s', ts_utc) AS INTEGER) BETWEEN ? AND ? "
        "GROUP BY 1 HAVING n>=200 ORDER BY 1", (lo - 3600, hi + 3600)).fetchall()]
    print("symbols", len(markets), flush=True)

    honest_from = int(first_rcpt) + 3600      # 영수증이 실제로 존재하는 구간의 시작(첫 수신 + 60분 여유)
    out["window"]["honest_from_ts"] = honest_from
    out["window"]["honest_from_kst"] = datetime.fromtimestamp(honest_from, KST).isoformat()
    out["window"]["honest_days_kst"] = round((hi - honest_from) / 86400.0, 2)
    all_rows = []
    cov_all = {a: [] for a in cfg["arms"]}
    cov_honest = {a: [] for a in cfg["arms"]}
    per_sym = []
    for i, sym in enumerate(markets):
        arr = load_up_symbol(con, sym, lo - 7200, hi + 7200)
        if arr is None:
            continue
        cands, cov = scan_symbol(arr, cfg)
        for a in cfg["arms"]:
            all_rows.extend(cands[a])
            cov_all[a].extend(cov[a])
        # 정직 구간 커버리지: 결정 시각이 honest_from 이후인 격자만
        nd = [int((arr["ts"][g] + 60) >= honest_from) for g in
              np.flatnonzero((arr["ts"] % cfg["grid_sec"]) == 0)]
        for a in cfg["arms"]:
            cv = cov[a]
            cov_honest[a].extend([v for v, keep in zip(cv, nd) if keep])
        per_sym.append({"symbol": sym, "bars": int(len(arr["ts"])),
                        "receipts": int(np.isfinite(arr["recv"]).sum()),
                        "signals": {a: len(cands[a]) for a in cfg["arms"]}})
        if (i + 1) % 50 == 0:
            print(i + 1, "symbols", "rss", rss(), "cands",
                  {a: sum(1 for r in all_rows if r["arm"] == a) for a in cfg["arms"]}, flush=True)
    con.close()

    rows_honest = [r for r in all_rows if r["decision_ts"] >= honest_from]
    out["markets"]["UP"] = {
        "symbols_scanned": len(per_sym),
        "coverage_all_window": coverage_stats(cov_all),
        "coverage_honest_window": coverage_stats(cov_honest),
        "arms": {},
        "per_symbol_tail": per_sym[-3:],
        "honest_window_rule": ("A/B 본판정은 결정 시각이 첫 영수증 + 60분 이후인 구간만 쓴다. "
                               "영수증이 없던 11-18~11-21 구간에서는 R 팔이 아무것도 볼 수 없어 비교가 성립하지 않는다. "
                               "이 창 선택은 결과를 본 뒤가 아니라 영수증 시작 시각으로 기계적으로 정해진다."),
    }
    rows_by_arm = {a: apply_budget_and_gates([r for r in rows_honest if r["arm"] == a], cfg)
                   for a in cfg["arms"]}
    rows_all_arm = {a: apply_budget_and_gates([r for r in all_rows if r["arm"] == a], cfg)
                    for a in cfg["arms"]}
    dn = {}
    for a in cfg["arms"]:
        out["markets"]["UP"]["arms"][a] = stage_summary(rows_by_arm[a])
        out["markets"]["UP"].setdefault("arms_all_window", {})[a] = stage_summary(rows_all_arm[a])
        dn[a] = daily_nets(rows_by_arm[a])
        print(a, out["markets"]["UP"]["arms"][a], flush=True)
    from datetime import date
    out["markets"]["UP"]["per_day_honest"] = {
        str(d): {"kst_date": date.fromtimestamp(d * 86400 - 32400).isoformat(),
                 **{a: (dn[a][d][0] if d in dn[a] else None) for a in cfg["arms"]},
                 **{a + "_n": (dn[a][d][1] if d in dn[a] else 0) for a in cfg["arms"]}}
        for d in sorted(set().union(*[set(dn[a]) for a in cfg["arms"]]))}

    out["experiments"] = {
        "1_receipt_latency_R_vs_S": {
            "question": "수신 지연을 즉시(+60초)로 개선하면 비용 차감 성과가 달라지는가",
            "paired": paired_ci(dn["S"], dn["R"]),
            "arm_R": out["markets"]["UP"]["arms"]["R"], "arm_S": out["markets"]["UP"]["arms"]["S"],
        },
        "2_wider_targets_R_vs_RW": {
            "question": "같은 수신 자료에서 평가 대상(전 60분 수신봉 30→10개)을 넓히면 성과가 달라지는가",
            "paired": paired_ci(dn["RW"], dn["R"]),
            "arm_R": out["markets"]["UP"]["arms"]["R"], "arm_RW": out["markets"]["UP"]["arms"]["RW"],
        },
        "reference_P_vs_R": {
            "question": "현행 스캔 가정(사후 완전·300초)과 실제 수신 성과의 격차",
            "paired": paired_ci(dn["P"], dn["R"]),
            "arm_P": out["markets"]["UP"]["arms"]["P"], "arm_R": out["markets"]["UP"]["arms"]["R"],
        },
    }
    out["arms_order"] = cfg["arms"]

    # KR·US 재생 가능 구간
    for mk in ("KR", "US"):
        con2 = ro(DBS[mk])
        try:
            r0 = con2.execute("SELECT min(bar_ts), max(bar_ts) FROM bar_receipts").fetchone()
            out["markets"][mk] = kr_us_coverage(mk, con2, r0[0], r0[1], cfg)
            out["markets"][mk]["window_kst"] = [datetime.fromtimestamp(r0[0], KST).isoformat(),
                                                datetime.fromtimestamp(r0[1], KST).isoformat()]
            out["markets"][mk]["ab_verdict"] = (
                "A/B 불가" if out["markets"][mk]["ge30_pct"] < 5.0 else "부분 재생 가능")
        finally:
            con2.close()
        print(mk, out["markets"][mk], flush=True)

    out["rss_mb_end"] = rss()
    out["elapsed_sec"] = round(time.time() - t0, 1)
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print("out", OUT, "elapsed", out["elapsed_sec"], flush=True)


if __name__ == "__main__":
    main()
