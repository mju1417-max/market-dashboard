#!/usr/bin/env python3
"""gen3_forward_parity.py — UPBIT_GEN3 구현이 랩/독립검증과 같은 신호를 내는지 대조

`research/verify_gen3.py`(독립 재계산)의 벡터화 로직을 그대로 옮겨 한 KST 일자의
모든 (종목, 분) 후보를 계산하고, `research/forward_tracker.py`의 `eval_upbit_gen3`를
전진검증과 같은 방식(신호봉 시점의 4,200초 슬라이스 + KST 자정부터의 day_extremes 시드)으로
호출해 판정을 비교한다.

검사 대상
  · 검증 로직이 신호라고 한 봉  → 전진검증도 신호여야 함 (거짓 음성)
  · 거의 걸릴 뻔한 봉(pos≤0.5 & ret60≤−0.5 등) → 양쪽 판정이 같아야 함 (거짓 양성)

사용: python3 research/gen3_forward_parity.py [--day 2026-11-17] [--symbols 0]
읽기 전용(mode=ro). 아무 상태 파일도 쓰지 않는다.
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "research"))

from forward_tracker import eval_upbit_gen3, kst_midnight  # noqa: E402

KST = timezone(timedelta(hours=9))
DB = ROOT / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
LIQ = 1e7
POS_MAX = 0.15
RET60_MAX = -1.5
SLICE_SEC = 4200


def iso_utc(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def load_day(conn, day):
    """한 KST 일자 ±2시간의 모든 봉을 종목별로 돌려준다."""
    day0 = int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=KST).timestamp())
    day1 = day0 + 86400
    rows = conn.execute(
        "SELECT market, ts_utc, open, high, low, close, volume, trade_price"
        " FROM candles_1m WHERE ts_utc >= ? AND ts_utc < ? ORDER BY market, ts_utc",
        (iso_utc(day0 - 7200), iso_utc(day1 + 7200)),
    ).fetchall()
    out = {}
    for m, ts, o, h, l, c, v, tp in rows:
        t = int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S")
                .replace(tzinfo=timezone.utc).timestamp())
        if float(c) <= 0 or float(o) <= 0:
            continue
        out.setdefault(m, []).append(
            (t, float(o), float(h), float(l), float(c), float(v), float(tp))
        )
    return out, day0


def verify_mask(bars, day0):
    """verify_gen3.features/signal_of(UP)의 로직을 그대로 옮긴 벡터화 판정."""
    arr = np.asarray(bars, np.float64)
    t = arr[:, 0]
    day = np.floor((t + 9 * 3600) / 86400).astype(np.int64)
    col = (np.floor(((t + 9 * 3600) % 86400) / 60)).astype(np.int64)
    c, h, l = arr[:, 4], arr[:, 2], arr[:, 3]
    v = arr[:, 5]
    n = len(t)
    key = day * 1440 + col

    def back(delta):
        j = np.searchsorted(key, key - delta, side="right") - 1
        j2 = np.clip(j, 0, n - 1)
        same = (j >= 0) & (day[j2] == day) & (col[j2] <= col - delta)
        return np.where(same, c[j2], np.nan)

    ret60 = (c / back(60) - 1) * 100
    pos = np.full(n, np.nan)
    to60 = np.full(n, np.nan)
    starts = np.r_[0, np.flatnonzero(np.diff(day) != 0) + 1, n]
    for a, z in zip(starts[:-1], starts[1:]):
        sl = slice(a, z)
        hh = np.maximum.accumulate(h[sl])
        ll = np.minimum.accumulate(l[sl])
        pos[sl] = (c[sl] - ll) / np.maximum(hh - ll, 1e-9)
        cs = np.concatenate([[0.0], np.cumsum(c[sl] * v[sl])])
        cols = col[sl]
        jj = np.arange(len(cols))
        i60 = np.searchsorted(cols, cols - 59, side="left")
        to60[sl] = np.where(cols >= 59, cs[jj + 1] - cs[i60], np.nan)
    mask = (np.isfinite(to60) & (to60 >= LIQ) & (pos <= POS_MAX)
            & np.isfinite(ret60) & (ret60 <= RET60_MAX))
    return mask, pos, ret60, col, day


def day_seed(conn, day0, until_ts):
    """참고용: 전진검증이 실제로 쓰는 SQL 집계(파리티는 메모리 봉으로 같은 값을 만든다)."""
    rows = conn.execute(
        "SELECT market, MAX(high), MIN(low) FROM candles_1m"
        " WHERE ts_utc >= ? AND ts_utc < ? GROUP BY market",
        (iso_utc(day0), iso_utc(until_ts)),
    ).fetchall()
    return {m: (float(hi), float(lo)) for m, hi, lo in rows if hi and lo}


def day_ref(conn, until_ts):
    """참고용: 신호 조회구간 이전 마지막 종가(전진검증의 last_closes_before와 동일 SQL)."""
    rows = conn.execute(
        "SELECT x.market, x.ts_utc, x.close FROM candles_1m x"
        " JOIN (SELECT market m, MAX(ts_utc) mt FROM candles_1m"
        "       WHERE ts_utc < ? GROUP BY market) g"
        " ON x.market = g.m AND x.ts_utc = g.mt",
        (iso_utc(until_ts),),
    ).fetchall()
    out = {}
    for m, ts, close in rows:
        t = int(datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S")
                .replace(tzinfo=timezone.utc).timestamp())
        out[m] = (t, float(close))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--day", default="2026-11-17")
    ap.add_argument("--near", type=int, default=2,
                    help="종목당 '거의 걸린 뻔한' 봉 대조 수")
    ap.add_argument("--max-fires", type=int, default=4,
                    help="종목당 신호봉 대조 상한")
    args = ap.parse_args()

    conn = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    conn.row_factory = None
    data, day0 = load_day(conn, args.day)
    day_end = day0 + 86400
    n_sym = n_bar = n_fire = 0
    misses, extras = [], []
    for sym, bars in sorted(data.items()):
        if sym in ("KRW-USDT", "KRW-USDC"):
            continue
        mask, pos, ret60, col, day = verify_mask(bars, day0)
        # KST 일자 인덱스: day0은 KST 자정 → day 변수는 (t+9h)/86400 floor
        tgt_day = int(np.floor((day0 + 9 * 3600) / 86400))
        sel = [i for i in range(len(bars)) if day[i] == tgt_day]
        if not sel:
            continue
        n_sym += 1
        fires = [i for i in sel if mask[i]][:args.max_fires]
        tsel = set(fires)
        near = [i for i in sel
                if not mask[i] and np.isfinite(ret60[i]) and ret60[i] <= -0.5
                and np.isfinite(pos[i]) and pos[i] <= 0.5]
        if near:
            step = max(1, len(near) // max(1, args.near))
            for i in near[::step][:args.near]:
                tsel.add(i)
        for i in sorted(tsel):
            ts = bars[i][0]
            lo_i = None
            for j, b in enumerate(bars):
                if b[0] >= ts - SLICE_SEC:
                    lo_i = j
                    break
            sl = bars[lo_i:i + 1]
            seed_cut = ts - SLICE_SEC
            d0 = kst_midnight(ts)
            pre = [b for b in bars if d0 <= b[0] < seed_cut]
            seed = {sym: (max(b[2] for b in pre), min(b[3] for b in pre))} if pre else {}
            before = [b for b in bars if b[0] < seed_cut]
            refs = {sym: (before[-1][0], before[-1][4])} if before else {}
            ctx = {"symbol": sym, "day_seed": seed, "day_ref": refs,
                   "day_start": d0,
                   "pos_max": POS_MAX, "ret60_max": RET60_MAX, "turnover_min": LIQ}
            got = eval_upbit_gen3(sl, len(sl) - 1, ctx)
            n_bar += 1
            want = bool(mask[i])
            if want:
                n_fire += 1
            if want and not got:
                misses.append((sym, ts, round(float(pos[i]), 4),
                               round(float(ret60[i]), 3)))
            if got and not want:
                extras.append((sym, ts, got))
    conn.close()
    print("day=%s symbols=%d checked_bars=%d verify_fires=%d mismatches=%d"
          % (args.day, n_sym, n_bar, n_fire, len(misses) + len(extras)))
    for tag, lst in (("FALSE-NEGATIVE", misses), ("FALSE-POSITIVE", extras)):
        for item in lst[:10]:
            print("  %s %s" % (tag, item))
    return 0 if not misses and not extras else 1


if __name__ == "__main__":
    sys.exit(main())
