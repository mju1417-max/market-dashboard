#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제82차 트랙C — 2부: KR 14:30 이후 3종 비교 · 15:20 vs 15:30 종가 · US 프리마켓 · 3시장 미포착 분해.

경계
  · 원천은 읽기 전용. 제81차 트랙C 후보 원장(cand_*)·+5% 사건 원장(events_*)을 **재사용**하고
    (같은 원천·같은 규칙 버전), 이번 차수에서 달라진 것만 새로 계산한다.
  · CARDS 사후 +38% 같은 확정수익 환산 금지. '실측'과 '관측 불가'를 구분해 표기한다.

사용: python3 p2_kr_us_missed.py
"""
from __future__ import annotations

import glob
import json
import os
import sqlite3

import numpy as np
import polars as pl

WS = "<WORKSPACE>"
BASE = f"{WS}/research/.p81_track_c/out"
OUT = f"{WS}/research/.evo_20261124_track2/out"
KR_DB = f"{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
US_LIVE = f"{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
US_ARCH = (f"{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/"
           f"us_1m_full_20261109_20261124.db")
COST = {"UP": 0.20, "KR": 0.41, "US": 0.20}
KST = 9 * 3600


def ro(db):
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    con.execute("PRAGMA query_only=ON")
    con.execute("PRAGMA temp_store=MEMORY")   # /tmp 가 128MB tmpfs → 임시파일 금지
    return con


def load_cand(market):
    fs = sorted(glob.glob(f"{BASE}/cand_{market}_s0_*.parquet"))
    if not fs:
        return None
    cols = ["market", "symbol", "ts", "day", "family", "sig_close", "b_filled", "b_gross",
            "b_entry_ts", "b_exit_ts", "b_exit_reason", "b_fill_reason", "b_entry_px"]
    return pl.concat([pl.read_parquet(f, columns=cols) for f in fs], how="vertical_relaxed")


def load_events(market):
    fs = sorted(glob.glob(f"{BASE}/events_{market}*.parquet"))
    if not fs:
        return None
    return pl.concat([pl.read_parquet(f) for f in fs], how="vertical_relaxed")


# ── 1) KR 14:30 이후 3종 비교 ────────────────────────────────────────────────
def kr_late(d):
    e = d.filter((pl.col("family") == "B_GEN3") & pl.col("b_entry_ts").is_not_null()
                 & pl.col("b_entry_ts").is_not_nan())
    e = e.with_columns(((pl.col("b_entry_ts") + KST) % 86400).alias("tod"))
    e = e.filter(pl.col("b_gross").is_not_null() & pl.col("b_gross").is_not_nan())
    late = e.filter(pl.col("tod") >= 14 * 3600 + 30 * 60).sort("b_entry_ts")
    # 다음 거래일 재판정: 그 종목이 **다음 거래일에 같은 규칙이 다시 신호를 내면** 그 첫 진입을 쓴다
    #   (KR은 당일 60분 기준봉이 필요해 이른 신호가 10:00 이후에 나온다 → '재판정'도 그 시점)
    by_sym = {}
    for r in e.sort("b_entry_ts").iter_rows(named=True):
        by_sym.setdefault(r["symbol"], []).append(r)
    day_list = sorted({int(x) for x in d["day"].drop_nulls().unique().to_list()})
    next_day = {d0: day_list[i + 1] for i, d0 in enumerate(day_list[:-1])}
    rows = []
    for r in late.iter_rows(named=True):
        dd = int(r["day"])
        nd = next_day.get(dd)
        hit = None
        if nd is not None:
            for cand in by_sym.get(r["symbol"], []):
                if int(cand["day"]) >= nd and int(cand["b_filled"]) == 1:
                    hit = cand
                    break
        rows.append(dict(symbol=r["symbol"], day=dd, ts=int(r["b_entry_ts"]),
                         A_net=round(float(r["b_gross"]) - COST["KR"], 4),
                         B_net=0.0,
                         C_net=(round(float(hit["b_gross"]) - COST["KR"], 4) if hit else 0.0),
                         C_entered=int(hit is not None), C_day=(int(hit["day"]) if hit else None)))
    out = dict(n=len(rows), n_days=len({r["day"] for r in rows}))
    if not rows:
        return out
    for k in ("A", "B", "C"):
        v = np.array([r[k + "_net"] for r in rows], float)
        out[k] = dict(mean=round(float(v.mean()), 4), sum=round(float(v.sum()), 3),
                      win_pct=round(100 * float((v > 0).mean()), 1),
                      n_trades=int((v != 0).sum()))
    out["C_enter_rate"] = round(float(np.mean([r["C_entered"] for r in rows])), 4)

    def portfolio(key, slots=3, hold=7200, cooldown=1800):
        cash, openp, last = 100.0, [], {}
        pos = [r for r in rows if r[key + "_net"] != 0]
        pos.sort(key=lambda r: r["ts"])
        for r in pos:
            openp = [p for p in openp if p[1] > r["ts"]]
            if last.get(r["symbol"]) and r["ts"] - last[r["symbol"]] < cooldown:
                continue
            if len(openp) >= slots:
                continue
            notional = min(cash, (cash + sum(p[2] for p in openp)) / slots)
            if notional <= 0:
                continue
            cash += notional * r[key + "_net"] / 100.0
            openp.append((r["symbol"], r["ts"] + hold, notional))
            last[r["symbol"]] = r["ts"]
        return round(cash - 100.0, 4)

    out["portfolio_pct"] = {k: portfolio(k) for k in ("A", "B", "C")}
    out["daily"] = {}
    for dd in sorted({r["day"] for r in rows}):
        sub = [r for r in rows if r["day"] == dd]
        out["daily"][str(dd)] = {k: round(float(np.sum([r[k + "_net"] for r in sub])), 3)
                                 for k in ("A", "B", "C")}
    out["note"] = ("A=즉시 진입(기존), B=14:30 이후 진입 생략(거래 0), C=다음 거래일 같은 규칙 재신호 시 진입. "
                   "B·C는 진입하지 않은 신호를 0으로 두어 '알림당 순손익' 비교가 된다. 비용은 왕복 0.41%.")
    return out


def kr_close_check():
    """15:20~15:29 분봉 부재만으로 수집 누락을 확정하지 않는다 — 15:30 종가 봉과 대조."""
    con = ro(KR_DB)
    rows = con.execute("""
      SELECT symbol, d, n1520, last_tod, n_sess FROM (
        SELECT symbol, CAST((ts_utc + 32400)/86400 AS INTEGER) d,
               SUM(CASE WHEN ((ts_utc+32400)%86400) BETWEEN 55200 AND 55740 THEN 1 ELSE 0 END) n1520,
               MAX(((ts_utc+32400)%86400)) last_tod,
               COUNT(*) n_sess
        FROM candles_1m WHERE ((ts_utc+32400)%86400) BETWEEN 32400 AND 57000
        GROUP BY symbol, d)
    """).fetchall()
    con.close()
    n = len(rows)
    last = np.array([r[3] for r in rows], float)
    out = dict(symbol_days_in_session=n,
               no_bars_1520_1529=int(sum(1 for r in rows if (r[2] or 0) == 0)),
               last_bar_at_1500=int(((last >= 54000) & (last < 54120)).sum()),
               last_bar_1520_1529=int(((last >= 55200) & (last < 55800)).sum()),
               last_bar_at_1530=int((last >= 55800).sum()),
               max_last_tod=int(last.max()) if n else None)
    out["no_bars_1520_share_pct"] = round(100 * out["no_bars_1520_1529"] / n, 1) if n else None
    out["last_bar_at_1500_share_pct"] = round(100 * out["last_bar_at_1500"] / n, 1) if n else None
    out["has_1530_close_share_pct"] = round(100 * out["last_bar_at_1530"] / n, 1) if n else None
    out["interpretation"] = (
        "수집기가 대부분 종목을 15:00 봉에서 끊는다(마지막 봉 15:00). 15:30 종가 봉은 일부 종목일에만 있어 "
        "실제 종가 체결을 데이터로 확인할 수 없는 경우가 대부분이다. 따라서 '14:50대 마지막 관측가 청산'은 "
        "시장 특성이 아니라 수집 한계이며, 15:20~15:29 부재를 수집 누락으로 단정할 근거도 없다.")
    return out


def kr_exit_timing():
    out = {}
    for name, path in (("kr_s16", f"{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json"),
                       ("kr_vcp", f"{WS}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json")):
        try:
            doc = json.load(open(path))
        except Exception:
            continue
        tod = [((int(t["exit_ts_epoch"]) + KST) % 86400) // 60 for t in (doc.get("closed") or [])
               if t.get("exit_ts_epoch")]
        if not tod:
            out[name] = dict(n=0)
            continue
        out[name] = dict(
            n=len(tod),
            exits_after_1430=int(sum(1 for m in tod if m >= 870)),
            exits_after_1430_share_pct=round(100 * sum(1 for m in tod if m >= 870) / len(tod), 1),
            exits_1445_1500=int(sum(1 for m in tod if 885 <= m < 900)),
            exits_1445_1500_share_pct=round(100 * sum(1 for m in tod if 885 <= m < 900) / len(tod), 1),
            median_exit_min=float(np.median(tod)))
    return out


# ── 2) US 프리마켓 ──────────────────────────────────────────────────────────
def us_premarket():
    db = US_LIVE if os.path.exists(US_LIVE) else US_ARCH
    con = ro(db)
    rows = con.execute("""
      SELECT symbol, d, SUM(CASE WHEN tod < 52200 THEN 1 ELSE 0 END) n_pre,
             SUM(CASE WHEN tod < 52200 AND volume > 0 THEN 1 ELSE 0 END) n_pre_vol,
             SUM(CASE WHEN tod BETWEEN 52200 AND 75600 THEN 1 ELSE 0 END) n_reg,
             AVG(CASE WHEN tod < 52200 THEN volume END) v_pre,
             AVG(CASE WHEN tod BETWEEN 52200 AND 75600 THEN volume END) v_reg
      FROM (SELECT symbol, CAST(ts_utc/86400 AS INTEGER) d, (ts_utc%86400) tod, volume
            FROM candles_1m WHERE (ts_utc%86400) < 75600)
      GROUP BY symbol, d
    """).fetchall()
    con.close()
    n = len(rows)
    with_pre = [r for r in rows if (r[2] or 0) > 0]
    pre_zero = sum(1 for r in with_pre if (r[3] or 0) == 0)
    ratios = [r[5] / r[6] for r in rows if r[5] and r[6]]
    return dict(db=db, symbol_days=n,
                symbol_days_with_premarket_bars=len(with_pre),
                share_pct=round(100 * len(with_pre) / n, 1) if n else None,
                premarket_symboldays_all_zero_volume=pre_zero,
                premarket_zero_volume_share_pct=round(100 * pre_zero / len(with_pre), 1) if with_pre else None,
                premarket_vol_over_regular_median=round(float(np.median(ratios)), 4) if ratios else None,
                verdict=("프리마켓 봉이 있어도 거래량 0 구간이 섞여 있어 '가격이 움직였다'만으로 체결 가능성을 "
                         "확정할 수 없다. AUC 0.735는 예측 연구 결과로 유지하고 현 모델은 매수 추천에서 제외한다."))


# ── 3) 3시장 미포착 급등 분해 ────────────────────────────────────────────────
def missed_surge(market):
    d = load_cand(market)
    ev = load_events(market)
    if d is None or ev is None:
        return dict(error="no artifacts")
    ev = ev.filter(pl.col("th") == 5.0)      # +5% 사건만(2%·3% 문턱 행 제외)
    e = d.filter(pl.col("b_entry_ts").is_not_null() & pl.col("b_entry_ts").is_not_nan())
    b3 = e.filter(pl.col("family") == "B_GEN3").sort("ts")
    any_by = {}
    for r in e.select(["symbol", "ts"]).sort("ts").iter_rows():
        any_by.setdefault(r[0], []).append(int(r[1]))
    b3_by = {}
    for r in b3.select(["symbol", "ts", "b_filled", "b_exit_ts"]).iter_rows(named=True):
        b3_by.setdefault(r["symbol"], []).append(r)
    from collections import Counter, defaultdict
    cnt = Counter()
    tot = 0
    for r in ev.iter_rows(named=True):
        tot += 1
        if r.get("elig") != 1:
            cnt["수신전_관측불가"] += 1
            continue
        sym, t0 = r["symbol"], int(r["ts"])
        rows3 = b3_by.get(sym, [])
        ts3 = [x["ts"] for x in rows3]
        lo = np.searchsorted(ts3, t0 - 3600, "left")
        hi = np.searchsorted(ts3, t0, "right")
        if hi <= lo:
            a = any_by.get(sym, [])
            la = np.searchsorted(a, t0 - 3600, "left")
            ha = np.searchsorted(a, t0, "right")
            cnt["감시제외_평가누락" if ha <= la else "패턴부재"] += 1
            continue
        seg = rows3[lo:hi]
        filled = [x for x in seg if int(x["b_filled"] or 0) == 1 and x["b_exit_ts"] is not None]
        if not filled:
            cnt["신호있음_미체결"] += 1
        elif max(float(x["b_exit_ts"]) for x in filled) >= t0:
            cnt["포착_보유중이벤트"] += 1
        else:
            cnt["가격이탈_이벤트전청산"] += 1
    n = max(1, tot)
    return dict(n_events=tot,
                breakdown={k: dict(n=v, share_pct=round(100 * v / n, 1)) for k, v in cnt.most_common()},
                control=dict(
                    baseline_signals=int(b3.height),
                    baseline_rows_all_filled=bool(b3.height and float(b3["b_filled"].mean()) == 1.0),
                    note=("분해는 '이벤트 직전 60분 창에 그 종목의 기존(B_GEN3) 신호가 있었는가'로 판정했다. "
                          "제81차 후보 원장의 B_GEN3 행은 체결된 진입만 담고 있어(전 행 b_filled=1) '미체결' 버킷은 "
                          "이 원장으로 측정되지 않는다 — 미체결·슬롯 탈락은 UP 시간대 Shadow의 자체 원장"
                          "(EXPIRED_NO_FILL·SKIP_SLOT·차단)으로 측정한다.")),
                cards_note="CARDS 사후 +38% 같은 값을 당시 확정 가능한 수익으로 환산하지 않는다.")


def main():
    os.makedirs(OUT, exist_ok=True)
    d = load_cand("KR")
    res = dict(generated_for="제82차 트랙C 2부",
               reused=["research/.p81_track_c/out/cand_*_s0_*.parquet",
                       "research/.p81_track_c/out/events_*.parquet"],
               kr_late_3way=kr_late(d) if d is not None else dict(error="no KR cand"),
               kr_close_1520_1530=kr_close_check(),
               kr_exit_timing=kr_exit_timing(),
               us_premarket=us_premarket(),
               missed_surge={m: missed_surge(m) for m in ("UP", "KR", "US")})
    p = os.path.join(OUT, "p2_kr_us_missed.json")
    json.dump(res, open(p, "w"), ensure_ascii=False, indent=1)
    print("wrote", p)
    print(json.dumps(res, ensure_ascii=False, indent=1)[:5000])


if __name__ == "__main__":
    main()
