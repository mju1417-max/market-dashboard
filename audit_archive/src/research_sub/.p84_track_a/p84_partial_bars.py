#!/usr/bin/env python3
"""제84차 트랙A 2항 — US 부분봉(분 단위가 아닌 타임스탬프) 처리 비교.

원칙: 39,539행 원본을 일괄 내림/덮어쓰지 않는다. **연구용 조회에서만** 세 정책을 비교한다.
  RAW        : 저장된 행 그대로(현행). 행 하나 = 봉 하나.
  NORM_LAST  : 분 키 floor(ts_utc/60)*60 로 묶고 그 분의 **가장 늦은 행**(=최종 수신)을 쓴다.
  CONF_FIRST : 분 키로 묶고, 정렬된(ts_utc%60==0) 확정 봉이 있으면 그것을, 없으면 가장 늦은 행을 쓴다.
비교 항목: 봉 수, 5분 +5% 급등 신호(수·키), 60봉 특징 표본, 종가 경계 봉.

모두 읽기 전용. 산출 JSON만 쓴다.
"""
import json, os, sqlite3, hashlib
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
FULL = f"{ACT}/archive/us_1m_full_20261124T143553.db"
WORK = f"{ROOT}/research/.p84_track_a/partial_bars"
os.makedirs(WORK, exist_ok=True)
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")

W0 = int(datetime(2026, 11, 20, 8, 0, tzinfo=timezone.utc).timestamp())   # 11-20 03:00 ET
W1 = int(datetime(2026, 11, 24, 0, 0, tzinfo=timezone.utc).timestamp())


def main():
    out = {"kind": "p84_partial_bars", "at": datetime.now(KST).isoformat(),
           "source": FULL, "window_utc": [W0, W1], "policy": "연구용 조회에서만 비교, 원본 무변경"}
    c = sqlite3.connect(f"file:{FULL}?mode=ro", uri=True)
    c.execute("pragma temp_store=memory"); c.execute("pragma cache_size=-200000")
    q = lambda s, *p: c.execute(s, p).fetchone()[0]

    # 1) 규모
    out["scale"] = {
        "total_rows": q("select count(*) from candles_1m"),
        "partial_ts_rows": q("select count(*) from candles_1m where ts_utc%60<>0"),
        "partial_pct": round(q("select count(*) from candles_1m where ts_utc%60<>0") * 100.0
                             / q("select count(*) from candles_1m"), 3),
        "symbols_with_partial": q("select count(distinct symbol) from candles_1m where ts_utc%60<>0"),
        "distinct_minutes": q("select count(*) from (select distinct symbol, ts_utc/60 from candles_1m)"),
        "minutes_with_two_rows": q("""select count(*) from (select symbol, ts_utc/60 m, count(*) n
              from candles_1m group by symbol, ts_utc/60 having n>1)"""),
        "rows_in_two_row_minutes": q("""select coalesce(sum(n),0) from (select symbol, ts_utc/60 m, count(*) n
              from candles_1m group by symbol, ts_utc/60 having n>1)"""),
    }
    out["scale"]["row_inflation"] = out["scale"]["total_rows"] - out["scale"]["distinct_minutes"]
    out["scale"]["partial_seconds_distribution"] = dict(c.execute(
        """select ts_utc%60 s, count(*) from candles_1m where ts_utc%60<>0 group by s order by count(*) desc limit 10"""))

    # 세션별 행 vs 고유 분
    out["per_session"] = [
        {"et_date": r[0], "rows": r[1], "distinct_minutes": None, "inflation": None, "partial_rows": 0}
        for r in c.execute("""select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d order by d""")]
    part = dict(c.execute("""select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m
        where ts_utc%60<>0 group by d"""))
    for row in out["per_session"]:
        row["partial_rows"] = part.get(row["et_date"], 0)
        row["distinct_minutes"] = q("""select count(*) from (select distinct symbol, ts_utc/60 from candles_1m
             where date(ts_utc-5*3600,'unixepoch')=?)""", row["et_date"])
        row["inflation"] = row["rows"] - row["distinct_minutes"]

    # 2) 세 정책으로 봉 스트림 구성 (11-20~11-24)
    rows = list(c.execute("""select symbol, ts_utc, close, volume from candles_1m
         where ts_utc >= ? and ts_utc < ? order by symbol, ts_utc""", (W0, W1)))
    out["window_rows_raw"] = len(rows)

    def policy_stream(mode):
        cur_sym, cur_min, bucket = None, None, []

        def flush():
            if not bucket:
                return None
            if mode == "RAW":
                return max(bucket, key=lambda x: x[0])
            aligned = [b for b in bucket if b[0] % 60 == 0]
            if mode == "CONF_FIRST" and aligned:
                return max(aligned, key=lambda x: x[0])
            return max(bucket, key=lambda x: x[0])

        for sym, ts, cl, vol in rows:
            m = ts // 60
            if sym != cur_sym or m != cur_min:
                if bucket:
                    yield (cur_sym, cur_min, flush())
                cur_sym, cur_min, bucket = sym, m, []
            bucket.append((ts, cl, vol))
        if bucket:
            yield (cur_sym, cur_min, flush())

    streams = {m: list(policy_stream(m)) for m in ("RAW", "NORM_LAST", "CONF_FIRST")}
    out["window_bars"] = {m: len(v) for m, v in streams.items()}

    # 3) 5분 +5% 신호 — 분 키 기준(정규화 스트림에서 t와 t-5분 비교)
    def signals(stream):
        sig = set()
        prev = {}
        for sym, m, (ts, cl, vol) in stream:
            if cl < 1.0:
                prev[(sym, m)] = cl
                continue
            p0 = prev.get((sym, m - 5))
            if p0 is not None and p0 >= 1.0 and (cl / p0 - 1) >= 0.05:
                sig.add((sym, m * 60))
            prev[(sym, m)] = cl
        return sig

    sigs = {m: signals(v) for m, v in streams.items()}
    out["surge_5min"] = {m: len(v) for m, v in sigs.items()}
    out["surge_diff"] = {
        "raw_minus_norm": sorted(sigs["RAW"] - sigs["NORM_LAST"])[:20],
        "norm_minus_raw": sorted(sigs["NORM_LAST"] - sigs["RAW"])[:20],
        "raw_minus_norm_n": len(sigs["RAW"] - sigs["NORM_LAST"]),
        "norm_minus_raw_n": len(sigs["NORM_LAST"] - sigs["RAW"]),
        "conf_equals_norm": sigs["CONF_FIRST"] == sigs["NORM_LAST"],
        "conf_minus_norm_n": len(sigs["CONF_FIRST"] - sigs["NORM_LAST"]),
        "norm_minus_conf_n": len(sigs["NORM_LAST"] - sigs["CONF_FIRST"]),
    }

    # 4) 60봉 특징 표본(300종목, 11-23 정규장)
    syms = [r[0] for r in c.execute("""select distinct symbol from candles_1m where ts_utc between ? and ?
         order by symbol limit 300""",
        (int(datetime(2026, 11, 23, 14, 30, tzinfo=timezone.utc).timestamp()),
         int(datetime(2026, 11, 23, 21, 0, tzinfo=timezone.utc).timestamp())))]
    ph = ",".join("?" * len(syms))
    sub = list(c.execute(f"""select symbol, ts_utc, close from candles_1m where symbol in ({ph})
        and ts_utc >= ? and ts_utc <= ? order by symbol, ts_utc""", syms + [
        int(datetime(2026, 11, 23, 13, 0, tzinfo=timezone.utc).timestamp()),
        int(datetime(2026, 11, 23, 21, 0, tzinfo=timezone.utc).timestamp())]))

    def features(rows_):
        out_, cur, buf = {}, None, []
        for sym, ts, cl in rows_:
            if sym != cur:
                cur, buf = sym, []
            buf.append(cl)
            if len(buf) > 60:
                out_[(sym, ts)] = round(buf[-1] / buf[-61] - 1, 8)
        return out_

    def normalized_rows():
        cur_sym, cur_min, bucket = None, None, []

        def flush():
            if bucket:
                aligned = [b for b in bucket if b[0] % 60 == 0]
                pick = max(aligned, key=lambda x: x[0]) if aligned else max(bucket, key=lambda x: x[0])
                return (cur_sym, cur_min * 60, pick[1])
        for sym, ts, cl in sub:
            m = ts // 60
            if sym != cur_sym or m != cur_min:
                if bucket:
                    yield flush()
                cur_sym, cur_min, bucket = sym, m, []
            bucket.append((ts, cl))
        if bucket:
            yield flush()

    f_raw = features(sub)
    f_norm = features(normalized_rows())
    out["features_60"] = {"raw_points": len(f_raw), "norm_points": len(f_norm),
                          "norm_conf_same": f_norm == features(
                              (r for r in normalized_rows())),
                          "differing_points": sum(1 for k in f_norm if f_raw.get(k) != f_norm[k]),
                          "note": "정규화 스트림은 봉 수가 줄어 특징 시점도 줄어든다(중복 분 제거)."}
    # 같은 시점에서의 값 차이
    common = [k for k in f_norm if k in f_raw]
    out["features_60"]["common_points"] = len(common)
    out["features_60"]["value_diff_on_common"] = sum(1 for k in common if f_raw[k] != f_norm[k])

    # 5) 부분봉이 확정봉을 가리는 사례(같은 분 2행)
    ex = list(c.execute("""select symbol, ts_utc/60*60 m, count(*), min(ts_utc), max(ts_utc)
        from candles_1m group by symbol, ts_utc/60 having count(*)>1 limit 5"""))
    out["masking_examples"] = [
        {"symbol": s, "minute_kst": datetime.fromtimestamp(m + 32400, timezone.utc).strftime("%Y-%m-%dT%H:%M"),
         "rows": n, "first_ts_mod": f % 60, "last_ts_mod": l % 60}
        for s, m, n, f, l in ex]
    out["masking_rule"] = ("분 키로 접는 분석에서 '먼저 본 행'을 쓰면 확정봉(정렬)이 미완성봉(비정렬)에게 "
                           "가려질 수 있다. CONF_FIRST(정렬봉 우선)가 그 경우를 막는다.")

    # 6) 종가 경계(16:00 ET = 21:00 UTC) 봉 확인
    close_utc = int(datetime(2026, 11, 23, 21, 0, tzinfo=timezone.utc).timestamp())
    out["close_bar_11_23"] = {
        "bars_at_1600_et": q("select count(*) from candles_1m where ts_utc=?", close_utc),
        "partial_in_1559_minute": q("""select count(*) from candles_1m where ts_utc/60=? and ts_utc%60<>0""", close_utc // 60 - 1),
        "max_ts_kst_that_minute": c.execute("""select max(ts_kst) from candles_1m where ts_utc between ? and ?""",
                                           (close_utc - 120, close_utc + 120)).fetchone()[0],
    }
    c.close()
    p = f"{WORK}/partial_bars_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(out, open(p, "w"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps(out, ensure_ascii=False, indent=1, default=str))
    print("WROTE", p)


if __name__ == "__main__":
    main()
