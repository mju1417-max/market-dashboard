#!/usr/bin/env python3
"""94차 ② 진입 전 특징 추출 — 추가 40건 vs 기존 1,473건 (읽기 전용).

모든 특징은 **신호봉(signal_bar_ts) 종가 시점까지 관측 가능한 값**만 쓴다(사후 정보 없음).
  · r15/r30/r60/r120 : 종가 대비 k분 전 종가 수익률
  · day_pos          : 당일(KST 00:00~) 고저 범위 내 현재 위치
  · day_ret          : 당일 첫 봉 시가 대비 현재가
  · dist_high        : 당일 고점 대비 거리
  · turnover60       : 최근 60봉 체결대금 합(quote = close*volume)
  · vol_accel        : 최근 60분 체결대금 / 그 직전 60분
  · btc_r30/btc_r60  : 같은 시각 KRW-BTC 수익률(시장 방향)
  · minute_of_day    : KST 분
  · recv_lag_sec     : 수집 지연(신호 확정 - 봉 시각)
"""
import json
import sys
from collections import defaultdict
from datetime import timedelta

import p94_40trades_common as C


def btc_series(conn):
    rows = conn.execute(
        "SELECT ts_utc, close FROM candles_1m WHERE market='KRW-BTC' ORDER BY ts_utc").fetchall()
    return dict(rows)


def day_bounds(conn, symbol, kst_date, cache, until_utc):
    """당일(KST 00:00)부터 **신호봉 시각까지**의 고저 — 사후 봉을 쓰면 look-ahead 가 된다."""
    key = (symbol, kst_date, until_utc)
    if key in cache:
        return cache[key]
    lo = C.utc_key(kst_date)
    hi_next = C.utc_key(kst_date + timedelta(days=1))
    hi = min(hi_next, until_utc)  # 문자열 비교로 더 이른 쪽까지 (until 은 포함)
    # BETWEEN 상한을 포함하기 위해 +1초 문자열을 쓴다(분 단위 키라 '<= t' 는 t 다음 분을 배제)
    hi_excl = C.utc_key(kst_date + timedelta(minutes=1)) if False else None
    if hi == hi_next:
        hi_clause, hi_param = "<?", hi_next
    else:
        hi_clause, hi_param = "<=?", hi
    r = conn.execute(
        "SELECT MIN(low), MAX(high), MIN(ts_utc), MAX(ts_utc) FROM candles_1m "
        "WHERE market=? AND ts_utc>=? AND ts_utc" + hi_clause, (symbol, lo, hi_param)).fetchone()
    first_open = conn.execute(
        "SELECT open FROM candles_1m WHERE market=? AND ts_utc>=? AND ts_utc<? "
        "ORDER BY ts_utc LIMIT 1", (symbol, lo, hi_next)).fetchone()
    val = None
    if r and r[0] is not None:
        val = {"low": r[0], "high": r[1], "first_open": first_open[0] if first_open else None}
    cache[key] = val
    return val


def features_for(conn, btc, row, day_cache):
    sb = row.get("signal_bar_ts")
    if not sb:
        return {"feature_status": "no_signal_bar"}
    dt = C.kst_dt(sb)
    if dt is None:
        return {"feature_status": "bad_signal_bar"}
    t = C.utc_key(dt)
    lo = C.utc_key(dt - timedelta(minutes=130))
    bars = conn.execute(
        "SELECT ts_utc, close, volume FROM candles_1m WHERE market=? AND ts_utc>=? AND ts_utc<=? "
        "ORDER BY ts_utc", (row["symbol"], lo, t)).fetchall()
    if not bars:
        return {"feature_status": "no_bars"}
    by_ts = {b[0]: b for b in bars}
    cur = by_ts.get(t)
    if cur is None:
        return {"feature_status": "signal_bar_missing"}
    close = cur[1]

    def ret(k):
        # 대상 분봉이 비어 있으면(유동성 낮은 종목의 결측) 10분 이내 **직전 관측봉**을 쓴다.
        past = C.utc_key(dt - timedelta(minutes=k))
        p = by_ts.get(past)
        used = past
        if p is None:
            for back in range(1, 11):
                cand = C.utc_key(dt - timedelta(minutes=k + back))
                if cand in by_ts:
                    p = by_ts[cand]; used = cand; break
        if not p or not p[1]:
            return None
        return round((close / p[1] - 1.0) * 100.0, 3)

    # 60분 체결대금(현재 봉 포함 최근 60봉)
    last60 = bars[-60:]
    prev60 = bars[-120:-60]
    turn60 = sum(b[1] * b[2] for b in last60 if b[1] and b[2])
    turn_prev = sum(b[1] * b[2] for b in prev60 if b[1] and b[2])
    db_ = day_bounds(conn, row["symbol"], dt.replace(hour=0, minute=0, second=0), day_cache, t)
    day_pos = dist_high = day_ret = None
    if db_:
        if db_["high"] and db_["low"] is not None and db_["high"] > db_["low"]:
            day_pos = round((close - db_["low"]) / (db_["high"] - db_["low"]), 4)
        if db_["high"]:
            dist_high = round((close / db_["high"] - 1.0) * 100.0, 3)
        if db_["first_open"]:
            day_ret = round((close / db_["first_open"] - 1.0) * 100.0, 3)
    # 시장 방향(BTC)
    def btc_ret(k):
        p = btc.get(C.utc_key(dt - timedelta(minutes=k)))
        c0 = btc.get(t)
        if not p or not c0:
            return None
        return round((c0 / p - 1.0) * 100.0, 3)

    m = row.get("metrics") or {}
    return {
        "feature_status": "ok",
        "r15": ret(15), "r30": ret(30), "r60": ret(60), "r120": ret(120),
        "day_pos": day_pos, "dist_high_pct": dist_high, "day_ret_pct": day_ret,
        "turnover60_krw": round(turn60, 1) if turn60 else None,
        "vol_accel": round(turn60 / turn_prev, 3) if turn_prev else None,
        "btc_r30": btc_ret(30), "btc_r60": btc_ret(60),
        "minute_of_day": dt.hour * 60 + dt.minute,
        "kst_hour": dt.hour,
        "recv_lag_sec": row.get("recv_lag_sec"),
        "entry_delay_sec": row.get("entry_delay_sec"),
        "entry_after_decision_sec": row.get("entry_after_decision_sec"),
        "price": close,
        "log10_price": round(__import__("math").log10(close), 3) if close and close > 0 else None,
        # 장부에 이미 있던 값(교차 확인용)
        "m_ret60": m.get("ret_60m_pct"), "m_intraday_pos": m.get("intraday_pos"),
        "m_turnover60": m.get("turnover_60m_krw"), "m_minute": m.get("kst_minute_of_day"),
    }


def build(rows, conn, btc):
    cache = {}
    out = []
    miss = 0
    for r in rows:
        f = features_for(conn, btc, r, cache)
        if f.get("feature_status") != "ok":
            miss += 1
        f2 = dict(f)
        f2.update({"id": r["id"], "symbol": r["symbol"], "track": r.get("track"),
                   "settled_at": r.get("settled_at"), "signal_bar_ts": r.get("signal_bar_ts"),
                   "pnl_pct": r["pnl_pct"], "exit_reason": r.get("exit_reason"),
                   "mfe_pct": r.get("mfe_pct"), "mae_pct": r.get("mae_pct")})
        out.append(f2)
    return out, miss


def main():
    L = C.load_up_ledger()
    base = C.cohort(L["closed"], None, C.CUT_PREV)
    new = C.cohort(L["closed"], C.CUT_PREV, C.CUT_AUDIT)
    after = C.cohort(L["closed"], C.CUT_AUDIT, "2026-11-27T23:59:59")
    conn, src = C.candle_conn()
    btc = btc_series(conn)
    print("db", src, "btc rows", len(btc), file=sys.stderr)
    fb, mb = build(base, conn, btc)
    fn, mn = build(new, conn, btc)
    fa, ma = build(after, conn, btc)
    out = {"db_source": src, "btc_rows": len(btc),
           "base_missing": mb, "new_missing": mn, "after_missing": ma,
           "base_n": len(fb), "new_n": len(fn), "after_n": len(fa)}
    with open("p94_features.json", "w", encoding="utf-8") as f:
        json.dump({"meta": out, "base": fb, "new": fn, "after": fa}, f, ensure_ascii=False)
    print(json.dumps(out, ensure_ascii=False))


if __name__ == "__main__":
    main()
