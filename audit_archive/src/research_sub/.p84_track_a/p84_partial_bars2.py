#!/usr/bin/env python3
"""제84차 트랙A 2항(보정) — 부분봉 처리 3정책 비교: 행 단위 vs 분 정규화 vs 확정봉 우선.

수정: 앞선 스크립트는 RAW 도 분 키로 묶어 세 정책이 같게 나왔다(측정 오류).
여기서는 RAW 를 **행 하나 = 봉 하나**로 다시 세운다.
"""
import json, os, sqlite3
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9)); ET = timezone(timedelta(hours=-5))
ROOT = "<WORKSPACE>"
FULL = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261124T143553.db"
WORK = f"{ROOT}/research/.p84_track_a/partial_bars"
os.makedirs(WORK, exist_ok=True)
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")
W0 = int(datetime(2026, 11, 20, 8, 0, tzinfo=timezone.utc).timestamp())
W1 = int(datetime(2026, 11, 24, 0, 0, tzinfo=timezone.utc).timestamp())


def main():
    out = {"kind": "p84_partial_bars_v2", "at": datetime.now(KST).isoformat(), "source": FULL,
           "window_utc": [W0, W1]}
    c = sqlite3.connect(f"file:{FULL}?mode=ro", uri=True)
    c.execute("pragma temp_store=memory"); c.execute("pragma cache_size=-200000")
    q = lambda s, *p: c.execute(s, p).fetchone()[0]

    # 1) 같은 분에 2행인 경우의 값 차이(확정봉 정렬행 vs 부분행)
    dup = list(c.execute("""
        select d.symbol, d.m, al.close, pa.close, al.volume, pa.volume, al.ts_utc, pa.ts_utc
        from (select symbol, ts_utc/60 m, count(*) n from candles_1m group by symbol, ts_utc/60 having n>1) d
        join candles_1m al on al.symbol=d.symbol and al.ts_utc=d.m*60
        join candles_1m pa on pa.symbol=d.symbol and pa.ts_utc/60=d.m and pa.ts_utc%60<>0
    """))
    diffs, vol_diffs = [], []
    for sym, m, ca, cp, va, vp, ta, tp in dup:
        if ca:
            diffs.append(abs(cp / ca - 1))
        vol_diffs.append(abs((vp or 0) - (va or 0)))
    n = len(diffs)
    out["duplicate_minutes"] = {
        "pairs": len(dup),
        "close_diff_pct": {
            "mean": round(sum(diffs) / n * 100, 4) if n else None,
            "p50": round(sorted(diffs)[n // 2] * 100, 4) if n else None,
            "p95": round(sorted(diffs)[int(n * 0.95)] * 100, 4) if n else None,
            "max": round(max(diffs) * 100, 4) if n else None,
            "over_0_1pct": sum(1 for d in diffs if d > 0.001),
            "over_1pct": sum(1 for d in diffs if d > 0.01),
        },
        "partial_volume_zero_share": round(sum(1 for v in vol_diffs if v == 0) / len(vol_diffs), 4) if vol_diffs else None,
        "note": "정렬행(확정)과 같은 분의 부분행은 가격·거래량이 다르다. 마지막 관측가를 쓰면 값이 흔들린다.",
    }

    # 2) 세 스트림
    rows = list(c.execute("""select symbol, ts_utc, close, volume from candles_1m
        where ts_utc >= ? and ts_utc < ? order by symbol, ts_utc""", (W0, W1)))

    def grouped_stream(mode):
        cur_sym, cur_min, bucket = None, None, []

        def flush():
            aligned = [b for b in bucket if b[0] % 60 == 0]
            if mode == "CONF_FIRST" and aligned:
                pick = max(aligned, key=lambda x: x[0])
            else:
                pick = max(bucket, key=lambda x: x[0])
            return (cur_sym, cur_min * 60, pick[1], pick[2])
        for sym, ts, cl, vol in rows:
            m = ts // 60
            if sym != cur_sym or m != cur_min:
                if bucket:
                    yield flush()
                cur_sym, cur_min, bucket = sym, m, []
            bucket.append((ts, cl, vol))
        if bucket:
            yield flush()

    raw = [(s, ts, cl, vol) for s, ts, cl, vol in rows]
    norm = list(grouped_stream("NORM_LAST"))
    conf = list(grouped_stream("CONF_FIRST"))
    out["bars"] = {"RAW": len(raw), "NORM_LAST": len(norm), "CONF_FIRST": len(conf),
                   "window_rows": len(rows)}

    # 3) 스캐너 규칙(6행 lookback, span<=600s, +5%) — 현행 방식
    def rule6(stream):
        sig, cur, buf = [], None, []
        for sym, ts, cl, vol in stream:
            if sym != cur:
                cur, buf = sym, []
            buf.append((ts, cl))
            if len(buf) > 6:
                buf.pop(0)
            if len(buf) == 6:
                t0_, p0 = buf[0]
                if p0 >= 1.0 and cl >= 1.0 and (ts - t0_) <= 600 and (cl / p0 - 1) >= 0.05:
                    sig.append((sym, ts, ts - t0_))
        return sig

    s_raw = rule6(raw)
    s_norm = rule6(norm)
    s_conf = rule6(conf)
    k = lambda sig: {(a, b // 60) for a, b, _ in sig}
    out["rule6_signals"] = {
        "RAW": len(s_raw), "NORM_LAST": len(s_norm), "CONF_FIRST": len(s_conf),
        "raw_span_under_300s": sum(1 for _, _, sp in s_raw if sp < 300),
        "raw_span_under_300s_share": round(sum(1 for _, _, sp in s_raw if sp < 300) / len(s_raw), 4) if s_raw else None,
        "raw_span_seconds_dist": _dist([sp for _, _, sp in s_raw]),
        "raw_only_n": len(k(s_raw) - k(s_norm)), "norm_only_n": len(k(s_norm) - k(s_raw)),
        "conf_only_n": len(k(s_conf) - k(s_norm)), "norm_only_vs_conf_n": len(k(s_norm) - k(s_conf)),
        "raw_minus_norm_examples": sorted(k(s_raw) - k(s_norm))[:10],
    }

    # 4) 정확한 5분 규칙(분 키 t-300초) — 정규화/확정 두 정책만 비교 가능
    def rule5(stream):
        sig, prev = [], {}
        for sym, ts, cl, vol in stream:
            if cl >= 1.0:
                p0 = prev.get((sym, ts - 300))
                if p0 is not None and p0 >= 1.0 and (cl / p0 - 1) >= 0.05:
                    sig.append((sym, ts))
            prev[(sym, ts)] = cl
        return sig

    s5n, s5c = rule5(norm), rule5(conf)
    out["rule5_signals"] = {"NORM_LAST": len(s5n), "CONF_FIRST": len(s5c),
                            "identical": set(s5n) == set(s5c)}

    # 5) 세션별 행 팽창
    out["per_session"] = []
    part = dict(c.execute("""select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m
        where ts_utc%60<>0 group by d"""))
    for d, n in c.execute("select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d order by d"):
        dm = q("""select count(*) from (select distinct symbol, ts_utc/60 from candles_1m
             where date(ts_utc-5*3600,'unixepoch')=?)""", d)
        out["per_session"].append({"et_date": d, "rows": n, "distinct_minutes": dm,
                                   "inflation": n - dm,
                                   "inflation_pct": round((n - dm) * 100.0 / n, 3),
                                   "partial_rows": part.get(d, 0)})

    # 6) 마지막 관측가 오차 — 세션 종료 직전 1분
    last_rows = list(c.execute("""
        select symbol, max(ts_utc) from candles_1m
        where ts_utc between ? and ? group by symbol""",
        (int(datetime(2026, 11, 23, 20, 55, tzinfo=timezone.utc).timestamp()),
         int(datetime(2026, 11, 24, 6, 10, tzinfo=timezone.utc).timestamp()))))
    mismatch = 0
    checked = 0
    for sym, ts in last_rows[:600]:
        if ts % 60 == 0:
            continue
        aligned = c.execute("select close from candles_1m where symbol=? and ts_utc=?", (sym, ts // 60 * 60)).fetchone()
        mine = c.execute("select close from candles_1m where symbol=? and ts_utc=?", (sym, ts)).fetchone()
        if aligned and mine and aligned[0]:
            checked += 1
            if abs(mine[0] / aligned[0] - 1) > 0.001:
                mismatch += 1
    out["last_observation"] = {"symbols_checked": checked, "close_diff_over_0_1pct": mismatch,
                              "note": "종목의 '마지막 행'이 부분행이면 그 close가 확정봉 close와 다를 수 있다."}
    c.close()
    p = f"{WORK}/partial_bars_v2_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(out, open(p, "w"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps(out, ensure_ascii=False, indent=1, default=str))
    print("WROTE", p)


def _dist(vals):
    if not vals:
        return {}
    v = sorted(vals)
    return {"min": v[0], "p25": v[len(v) // 4], "p50": v[len(v) // 2],
            "p75": v[3 * len(v) // 4], "max": v[-1]}


if __name__ == "__main__":
    main()
