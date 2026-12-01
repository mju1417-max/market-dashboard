#!/usr/bin/env python3
"""
Multi-strategy 1-minute candle backtester across Upbit, KR stocks, and US stocks.
Evaluates pre-surge entry signals with a 30-minute forward window and 30-minute
per-symbol cooldown to avoid double-counting consecutive trigger minutes.

Baseline and S1-S5 are unchanged (30-bar window measured from the signal close).
S6_sustained_trend is the 5-minute-cadence strategy: it accepts the execution
delay the scheduler imposes (entry at the open of the 5th bar after the signal)
and is scored on a 30- and a 60-minute hold window from that entry.

Usage:
    python3 research/backtest_strategies.py --market all --limit 0
    python3 research/backtest_strategies.py upbit kr          # positional form
"""
import argparse
import json
import sqlite3
import statistics
import sys
from pathlib import Path

DBS = {
    "upbit": ("scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db", "market"),
    "kr": ("scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", "symbol"),
    "us": ("scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", "symbol"),
}

FORWARD_BARS = 30
COOLDOWN_BARS = 30
LOOKBACK_BARS = 60

# ---------------------------------------------------------------- S6 spec
# 5분 주기 실행에 맞춘 추세 지속형: 60분 +3~+12% 상승, 거래량 유입, 최근 20분
# 안의 얕은 눌림(-0.2~-3%) 뒤 고점권(직전 20봉 고점 -0.2% 이내) 재돌파.
S6_DELAY_BARS = 5        # 신호 확정 후 5분(5봉) 지연 체결, 진입가 = 그 봉 시가
S6_HOLD_BARS = 60        # 60분 보유창 (진입 다음 봉부터 60봉)
S6_HOLD_BARS_30 = 30     # S1~S5와 같은 30분 보유창 비교용
S6_RET60_MIN = 3.0
S6_RET60_MAX = 12.0
S6_INFLOW_X = 1.5        # 최근 15봉 평균 거래량 / 60봉 평균
S6_DIP_MIN = 0.2         # 직전 20봉 고점 대비 최소 눌림 폭(%)
S6_DIP_MAX = 3.0         # 60분 고점 대비 최대 눌림 폭(%), 더 깊으면 추세 훼손
S6_HIGH_ZONE = 0.998     # 종가가 직전 20봉 고점의 99.8% 이상
S6_MAX_UPPER_WICK = 0.4
S6_MIN_CLOSE_POS = 0.6   # 봉 내 종가 위치
S6_RET5_MIN = -1.0       # 최근 5분 급락 배제
S6_RET5_MAX = 4.0        # 이미 폭발한 구간 배제


def eval_s6(rows, i):
    """5분 지연 실행용 추세 지속형 조건. 맞으면 지표 dict, 아니면 None."""
    if i < 61:
        return None
    o, h, l, c, v = rows[i][1], rows[i][2], rows[i][3], rows[i][4], rows[i][5]
    if c <= 0 or o <= 0:
        return None
    vol_60 = sum(rows[j][5] for j in range(i - 60, i)) / 60.0
    if vol_60 <= 0:
        return None
    c_60 = rows[i - 60][4]
    if c_60 <= 0:
        return None
    ret_60 = (c - c_60) / c_60 * 100.0
    if ret_60 < S6_RET60_MIN or ret_60 > S6_RET60_MAX:
        return None

    vol_15 = sum(rows[j][5] for j in range(i - 14, i + 1)) / 15.0
    inflow = vol_15 / vol_60
    if inflow < S6_INFLOW_X:
        return None

    hi_60 = max(rows[j][2] for j in range(i - 59, i + 1))
    hi_20_prev = max(rows[j][2] for j in range(i - 19, i))
    lo_20 = min(rows[j][3] for j in range(i - 19, i + 1))
    if hi_60 <= 0 or hi_20_prev <= 0:
        return None
    dip_pct = (lo_20 / hi_60 - 1.0) * 100.0
    if dip_pct > -S6_DIP_MIN or dip_pct < -S6_DIP_MAX:
        return None
    if c < hi_20_prev * S6_HIGH_ZONE:
        return None

    bar_range = h - l
    if bar_range <= 0:
        return None
    upper_wick = (h - max(o, c)) / bar_range
    if upper_wick > S6_MAX_UPPER_WICK:
        return None
    if (c - l) / bar_range < S6_MIN_CLOSE_POS:
        return None

    c_5 = rows[i - 5][4]
    if c_5 <= 0:
        return None
    ret_5 = (c - c_5) / c_5 * 100.0
    if ret_5 < S6_RET5_MIN or ret_5 > S6_RET5_MAX:
        return None

    return {
        "ret_60": ret_60,
        "inflow_x": inflow,
        "dip_pct": dip_pct,
        "upper_wick": upper_wick,
        "ret_5": ret_5,
    }


def forward_mfe_mae(rows, entry_idx, hold_bars, entry_price):
    """MFE/MAE (%) from entry_price over the bars after entry_idx."""
    end = entry_idx + 1 + hold_bars
    if end > len(rows):
        return None
    highs = [rows[j][2] for j in range(entry_idx + 1, end)]
    lows = [rows[j][3] for j in range(entry_idx + 1, end)]
    if not highs or not lows:
        return None
    return ((max(highs) - entry_price) / entry_price * 100.0,
            (min(lows) - entry_price) / entry_price * 100.0)


def eval_market(name: str, db_path: str, sym_col: str, limit: int = 0):
    if not Path(db_path).exists():
        return {"error": f"missing {db_path}"}
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    symbols = [r[0] for r in cur.execute(f"SELECT DISTINCT {sym_col} FROM candles_1m").fetchall()]
    if limit and limit > 0:
        symbols = symbols[:limit]

    strategies = {
        "S1_vol_spike_bull": [],
        "S2_tight_box_break": [],
        "S3_pullback_rebreak": [],
        "S4_steady_no_wick": [],
        "S5_1m_vol_6x_early": [],
    }
    s6_60 = []
    s6_30 = []
    baseline = []

    for sym in symbols:
        rows = cur.execute(
            f"SELECT ts_kst, open, high, low, close, volume FROM candles_1m "
            f"WHERE {sym_col}=? ORDER BY ts_utc ASC",
            (sym,),
        ).fetchall()
        n = len(rows)
        if n < LOOKBACK_BARS + FORWARD_BARS + 5:
            continue

        last_fired = {k: -999 for k in strategies}
        last_fired["S6"] = -999
        last_base = -999

        for i in range(LOOKBACK_BARS, n - FORWARD_BARS):
            o = rows[i][1]
            h = rows[i][2]
            l = rows[i][3]
            c = rows[i][4]
            v = rows[i][5]
            if c <= 0 or o <= 0:
                continue

            # 60m average volume per bar
            vol_60 = sum(rows[j][5] for j in range(i - 60, i)) / 60.0
            if vol_60 <= 0:
                continue

            # Forward 30m MFE/MAE from current close
            fut_highs = [rows[j][2] for j in range(i + 1, i + 1 + FORWARD_BARS)]
            fut_lows = [rows[j][3] for j in range(i + 1, i + 1 + FORWARD_BARS)]
            mfe = (max(fut_highs) - c) / c * 100.0
            mae = (min(fut_lows) - c) / c * 100.0

            # Sample baseline every 30 bars
            if i - last_base >= COOLDOWN_BARS:
                baseline.append((mfe, mae))
                last_base = i

            # 5m stats
            c_5 = rows[i - 5][4]
            ret_5 = (c - c_5) / c_5 * 100.0 if c_5 > 0 else 0.0
            vol_5 = sum(rows[j][5] for j in range(i - 4, i + 1)) / 5.0
            greens_5 = sum(1 for j in range(i - 4, i + 1) if rows[j][4] > rows[j][1])

            # 3m stats
            c_3 = rows[i - 3][4]
            ret_3 = (c - c_3) / c_3 * 100.0 if c_3 > 0 else 0.0
            vol_3 = sum(rows[j][5] for j in range(i - 2, i + 1)) / 3.0

            # 2m stats
            c_2 = rows[i - 2][4]
            ret_2 = (c - c_2) / c_2 * 100.0 if c_2 > 0 else 0.0
            vol_2 = sum(rows[j][5] for j in range(i - 1, i + 1)) / 2.0

            # 1m stats
            ret_1 = (c - rows[i - 1][4]) / rows[i - 1][4] * 100.0 if rows[i - 1][4] > 0 else 0.0

            # 30m box range (i-33 .. i-3)
            box_high = max(rows[j][2] for j in range(i - 33, i - 3))
            box_low = min(rows[j][3] for j in range(i - 33, i - 3))
            box_range = (box_high - box_low) / box_low * 100.0 if box_low > 0 else 999.0

            # 60m prior return & 10m pullback
            c_60 = rows[i - 60][4]
            ret_60 = (c - c_60) / c_60 * 100.0 if c_60 > 0 else 0.0
            c_12 = rows[i - 12][4]
            ret_pull = (rows[i - 2][4] - c_12) / c_12 * 100.0 if c_12 > 0 else 0.0

            # Upper wick ratio on current bar
            bar_range = h - l
            upper_wick = (h - max(o, c)) / bar_range if bar_range > 0 else 0.0

            # S1
            if i - last_fired["S1_vol_spike_bull"] >= COOLDOWN_BARS:
                if vol_5 >= 3.0 * vol_60 and ret_5 >= 0.5 and greens_5 >= 3:
                    strategies["S1_vol_spike_bull"].append((mfe, mae))
                    last_fired["S1_vol_spike_bull"] = i

            # S2
            if i - last_fired["S2_tight_box_break"] >= COOLDOWN_BARS:
                if box_range <= 1.5 and vol_3 >= 4.0 * vol_60 and ret_3 >= 0.8:
                    strategies["S2_tight_box_break"].append((mfe, mae))
                    last_fired["S2_tight_box_break"] = i

            # S3
            if i - last_fired["S3_pullback_rebreak"] >= COOLDOWN_BARS:
                if ret_60 >= 3.0 and ret_pull <= -0.5 and ret_2 >= 0.6 and vol_2 >= 2.5 * vol_60:
                    strategies["S3_pullback_rebreak"].append((mfe, mae))
                    last_fired["S3_pullback_rebreak"] = i

            # S4
            if i - last_fired["S4_steady_no_wick"] >= COOLDOWN_BARS:
                if greens_5 >= 4 and 0.5 <= ret_5 <= 2.0 and vol_5 >= 2.0 * vol_60 and upper_wick < 0.35:
                    strategies["S4_steady_no_wick"].append((mfe, mae))
                    last_fired["S4_steady_no_wick"] = i

            # S5
            if i - last_fired["S5_1m_vol_6x_early"] >= COOLDOWN_BARS:
                if v >= 6.0 * vol_60 and 0.4 <= ret_1 <= 2.5 and c > o:
                    strategies["S5_1m_vol_6x_early"].append((mfe, mae))
                    last_fired["S5_1m_vol_6x_early"] = i

            # S6 (5분 지연 체결 + 30/60분 보유창)
            entry_idx = i + S6_DELAY_BARS
            if (i - last_fired["S6"] >= COOLDOWN_BARS
                    and entry_idx + S6_HOLD_BARS < n
                    and eval_s6(rows, i)):
                entry_price = rows[entry_idx][1] or rows[entry_idx][4]
                if entry_price > 0:
                    got60 = forward_mfe_mae(rows, entry_idx, S6_HOLD_BARS, entry_price)
                    got30 = forward_mfe_mae(rows, entry_idx, S6_HOLD_BARS_30, entry_price)
                    if got60:
                        s6_60.append(got60)
                        s6_30.append(got30 or got60)
                        last_fired["S6"] = i

    def summarize(arr):
        if not arr:
            return {"n": 0}
        mfes = [x[0] for x in arr]
        maes = [x[1] for x in arr]
        hit3 = sum(1 for m in mfes if m >= 3.0) / len(arr) * 100.0
        hit5 = sum(1 for m in mfes if m >= 5.0) / len(arr) * 100.0
        med_mfe = statistics.median(mfes)
        med_mae = statistics.median(maes)
        rr = round(med_mfe / abs(med_mae), 2) if med_mae < 0 else None
        return {
            "n": len(arr),
            "hit_3pct": round(hit3, 1),
            "hit_5pct": round(hit5, 1),
            "med_mfe": round(med_mfe, 2),
            "med_mae": round(med_mae, 2),
            "rr": rr,
        }

    conn.close()
    return {
        "symbols": len(symbols),
        "baseline": summarize(baseline),
        "strategies": {k: summarize(v) for k, v in strategies.items()},
        "S6": {
            "spec": {
                "ret60": [S6_RET60_MIN, S6_RET60_MAX],
                "inflow_x": S6_INFLOW_X,
                "dip_pct": [-S6_DIP_MIN, -S6_DIP_MAX],
                "entry": "open of bar i+%d (5분 지연)" % S6_DELAY_BARS,
            },
            "hold_60m": summarize(s6_60),
            "hold_30m": summarize(s6_30),
        },
    }


def main():
    ap = argparse.ArgumentParser(description="1분봉 다중 전략 백테스트 (S1~S6)")
    ap.add_argument("markets", nargs="*", help="upbit / kr / us (기본: 전부)")
    ap.add_argument("--market", default=None, help="all 또는 쉼표 구분 시장 목록")
    ap.add_argument("--limit", type=int, default=0, help="시장별 종목 수 제한 (0=전체)")
    ap.add_argument("--out", default=None, help="결과 JSON 저장 경로")
    args = ap.parse_args()

    if args.market:
        targets = list(DBS.keys()) if args.market == "all" else [
            t.strip() for t in args.market.split(",") if t.strip()]
    elif args.markets:
        targets = args.markets
    else:
        targets = list(DBS.keys())

    out = {}
    for t in targets:
        if t in DBS:
            out[t] = eval_market(t, *DBS[t], limit=args.limit)
    text = json.dumps(out, ensure_ascii=False, indent=2)
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
