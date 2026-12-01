#!/usr/bin/env python3
"""86차 트랙C — UP/US(참고 KR) 1분봉 DB 용량 실측·증가율·다음 안전 작업창·보존 정책별 예상 용량.

읽기 전용. 운영 DB는 immutable=1 로 열고, 산출물은 research/.p86_track_c/artifacts 아래에만 쓴다.
"""
from __future__ import annotations

import json
import os
import sqlite3
import statistics
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ET = timezone(timedelta(hours=-5))
ROOT = "<WORKSPACE>"
W = f"{ROOT}/research/.p86_track_c"
ART = f"{W}/artifacts"
os.makedirs(ART, exist_ok=True)

DBS = {
    "UP": dict(
        path=f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
        key="market", ts="ts_utc", ts_kind="text",
        session_by="kst_day", ts_expr="substr(ts_kst,1,10)"),
    "US": dict(
        path=f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
        key="symbol", ts="ts_utc", ts_kind="int",
        session_by="et_day",
        ts_expr="date(ts_utc-5*3600,'unixepoch')"),
    "KR": dict(
        path=f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
        key="symbol", ts="ts_utc", ts_kind="int",
        session_by="kst_day", ts_expr="substr(ts_kst,1,10)"),
}
LIMIT = 512 * 1024 * 1024


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro&immutable=1", uri=True, timeout=120)
    c.execute("pragma temp_store=memory")
    return c


def iso(ts):
    return datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%d %H:%M")


def kst_hour(ts):
    return (ts + 9 * 3600) // 3600 * 3600


def aux(p):
    out = {}
    for e in ("-wal", "-shm", "-journal"):
        q = p + e
        out[e] = os.path.getsize(q) if os.path.exists(q) else 0
    return out


def one_db(name, cfg):
    p = cfg["path"]
    st = os.stat(p)
    c = ro(p)
    rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    syms = c.execute(f"select count(distinct {cfg['key']}) from candles_1m").fetchone()[0]
    receipts = c.execute("select count(*) from bar_receipts").fetchone()[0]
    max_ts = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    min_ts = c.execute("select min(ts_kst) from candles_1m").fetchone()[0]
    per_day = [(d, n) for d, n in c.execute(
        f"select {cfg['ts_expr']} d, count(*) from candles_1m group by d order by d")]
    per_hour = [(h, n) for h, n in c.execute(
        "select cast(received_at/3600 as int)*3600 h, count(*) from bar_receipts "
        "where received_at>=? group by h order by h", (int(time.time()) - 7 * 86400,))]
    receipts_recent = [(d, n) for d, n in c.execute(
        "select date(received_at+9*3600,'unixepoch') d, count(*) from bar_receipts "
        "group by d order by d")
        if True]
    fetch_log = c.execute("select count(*) from fetch_log").fetchone()[0]
    pc = c.execute("pragma page_count").fetchone()[0]
    ps = c.execute("pragma page_size").fetchone()[0]
    fl = c.execute("pragma freelist_count").fetchone()[0]
    rt = c.execute("select min(received_at), max(received_at) from bar_receipts").fetchone()
    c.close()
    # immutable 연결은 WAL을 무시하고 'delete'로 보고한다 → journal_mode는 일반 ro 연결에서 읽는다.
    c2 = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
    jm = c2.execute("pragma journal_mode").fetchone()[0]
    c2.close()

    bpr = st.st_size / rows if rows else None
    # 시간당 정상 vs 백필 분리: 최근 7일 시간별 삽입 건수에서 중앙값을 '정상', 중앙값의 2배 이상을 '백필 버스트'로 본다.
    vals = [n for _, n in per_hour]
    med = statistics.median(vals) if vals else 0
    p95 = (statistics.quantiles(vals, n=20)[-1] if len(vals) >= 20 else max(vals or [0]))
    bursts = [{"kst_hour": iso(h), "rows": n, "x_median": round(n / med, 2) if med else None}
              for h, n in per_hour if med and n >= 2 * med]
    normal_rows_h = med
    backfill_rows_7d = sum(b["rows"] - med for b in bursts) if med else 0
    # 주중 일별 증가(최근 3일, 마지막 날은 부분일 수 있어 제외)
    recent_days = [n for d, n in per_day][-4:-1]
    rows_per_day = statistics.median(recent_days) if recent_days else None
    mi_per_day = (rows_per_day * bpr / 1048576) if (rows_per_day and bpr) else None
    mi_per_h_normal = (normal_rows_h * bpr / 1048576) if bpr else None
    headroom = LIMIT - st.st_size
    days_to_limit = (headroom / 1048576 / mi_per_day) if mi_per_day else None

    # 보존 정책별 라이브 예상 용량(바이트/행 × 유지 행수 + 여유 3%)
    per_day_sorted = per_day
    policies = {}
    tail = [n for _, n in per_day_sorted]
    for k in (1, 2, 3, 5, 7, 10, 14):
        if len(tail) >= k:
            keep_rows = sum(tail[-k:])
            policies[f"keep_last_{k}_sessions"] = {
                "kept_days": [d for d, _ in per_day_sorted[-k:]],
                "rows": keep_rows,
                "est_mib": round(keep_rows * bpr / 1048576 * 1.03, 1),
            }
    return dict(
        name=name, path=p, at_kst=datetime.now(KST).isoformat(timespec="seconds"),
        bytes=st.st_size, mib=round(st.st_size / 1048576, 2),
        pct_of_512mib=round(st.st_size / LIMIT * 100, 2),
        headroom_mib=round(headroom / 1048576, 2),
        aux=aux(p), aux_total=sum(aux(p).values()), journal_mode=jm,
        page_count=pc, page_size=ps, freelist=fl,
        db_pages_mib=round(pc * ps / 1048576, 2),
        rows=rows, symbols=syms, receipts=receipts, fetch_log=fetch_log,
        min_ts_kst=min_ts, max_ts_kst=max_ts,
        receipts_range=[iso(rt[0]) if rt[0] else None, iso(rt[1]) if rt[1] else None],
        bytes_per_row=round(bpr, 2),
        per_day=per_day, per_hour_recent=per_hour,
        receipts_per_kst_day=receipts_recent,
        hourly_median_rows=med, hourly_p95_rows=p95,
        backfill_bursts=bursts, backfill_rows_7d=backfill_rows_7d,
        rows_per_day_recent=rows_per_day, mib_per_day_normal=round(mi_per_day, 2) if mi_per_day else None,
        mib_per_hour_normal=round(mi_per_h_normal, 3) if mi_per_h_normal else None,
        days_to_512=round(days_to_limit, 2) if days_to_limit else None,
        policies=policies,
    )


def safe_windows():
    """다음 안전 작업창 — 시장 세션 달력 기준(UP은 24시간, 저활동 시간대)."""
    now = datetime.now(KST)
    import sys
    sys.path.insert(0, f"{ROOT}/research")
    import us_market_calendar as CAL

    out = {"now_kst": now.isoformat(timespec="seconds"), "US": {}, "UP": {}, "KR": {}}
    # US: 다음 거래일 프리마켓 개시까지가 안전창. 오늘(휴장)이면 오늘 전체가 안전.
    now_epoch = int(now.timestamp())
    in_sess, info = CAL.gate(datetime.now(timezone.utc))
    # US: 지금이 세션(프리·정규·에프터) 중이면 오늘 세션 종료+유예까지가 '작업 금지', 그 뒤 첫 프리마켓 개시까지가 안전창.
    d = now.date()
    start = now
    if in_sess:
        sb = CAL.session_bounds(datetime.fromtimestamp(now_epoch, CAL.ET).date())
        start = datetime.fromtimestamp(sb["grace_end"], KST)
    target = None
    dd = start.date()
    for _ in range(10):
        if CAL.is_trading_day(dd):
            sb = CAL.session_bounds(dd)
            pre = datetime.fromtimestamp(sb["pre_open"], KST)
            if pre > start:
                target = pre
                break
        dd = dd + timedelta(days=1)
    if target:
        out["US"] = {"from_kst": start.isoformat(timespec="minutes"), "to_kst": target.isoformat(timespec="minutes"),
                     "hours": round((target - start).total_seconds() / 3600, 2),
                     "currently_in_session": in_sess, "session_kind": info.get("kind"),
                     "note": "미국 세션(프리마켓 04:00 ET ~ 에프터장 종료)과 유예 15분을 피한 창. 거래소 현지 달력 기준"}
    # US 세션 달력 요약(오늘~3일)
    days = []
    d = now.date()
    for _ in range(4):
        sb = CAL.session_bounds(d)
        days.append({"date_et": str(d), "trading": CAL.is_trading_day(d),
                     "early_close": sb.get("early_close"),
                     "regular_kst": [sb.get("kst_regular_open"), sb.get("kst_regular_close")],
                     "premarket_open_kst": datetime.fromtimestamp(sb["pre_open"], KST).isoformat(timespec="minutes") if sb.get("pre_open") else None,
                     "extended_close_kst": sb.get("kst_extended_close")})
        d = d + timedelta(days=1)
    out["US"]["calendar_next4"] = days
    # UP: 24시간. 영수증 시간별 중앙값으로 저활동 창(01~04시) 산출은 capacity에서. 여기선 정책만.
    out["UP"] = {"from_kst": (now + timedelta(days=0)).replace(hour=1, minute=30, second=0, microsecond=0).isoformat(timespec="minutes"),
                 "to_kst": (now.replace(hour=3, minute=30, second=0, microsecond=0)).isoformat(timespec="minutes"),
                 "note": "업비트는 24시간 거래. 01:30~03:30 KST가 시간당 삽입 중앙값 최저 구간이고, 04:00 복구 백필 버스트 직전이다"}
    out["KR"] = {"from_kst": "당일 15:45", "to_kst": "다음 거래일 08:30",
                 "note": "한국장 마감·채점(15:45/15:46) 이후 ~ 개장 전"}
    return out


def main():
    res = {"kind": "p86_track_c_capacity", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "limit_bytes": LIMIT, "dbs": {}}
    for n, cfg in DBS.items():
        t0 = time.time()
        res["dbs"][n] = one_db(n, cfg)
        res["dbs"][n]["seconds"] = round(time.time() - t0, 1)
        d = res["dbs"][n]
        print(f"{n}: {d['mib']}MiB ({d['pct_of_512mib']}%) rows={d['rows']} "
              f"normal={d['mib_per_day_normal']}MiB/day to512={d['days_to_512']}d "
              f"bursts={len(d['backfill_bursts'])}")
    res["safe_windows"] = safe_windows()
    # US 분할 효과 실측 대조(11-25 절체 전후)
    try:
        cut = json.load(open(f"{ROOT}/research/evaluation_summaries/us_cutover_20261125.json"))
        now = res["dbs"]["US"]
        added_rows = now["rows"] - cut["split"]["live"]["rows"]
        added_bytes = now["bytes"] - cut["split"]["live"]["bytes"]
        res["us_cutover_effect"] = {
            "pre_cutover_file": cut["before"],
            "post_cutover_live": {k: cut["split"]["live"][k] for k in ("bytes", "mib", "rows", "receipts", "min_ts_kst", "max_ts_kst")},
            "now": {k: now[k] for k in ("bytes", "mib", "rows", "receipts", "min_ts_kst", "max_ts_kst")},
            "rows_added_since_cutover": added_rows,
            "bytes_added_since_cutover": added_bytes,
            "bytes_from_rows_at_bpr": round(added_rows * now["bytes_per_row"]),
            "share_explained_by_rows": round(added_rows * now["bytes_per_row"] / added_bytes * 100, 2) if added_bytes else None,
            "cutover_at_kst": cut["at_kst"],
            "hours_since_cutover": round((datetime.now(KST) - datetime.fromisoformat(cut["at_kst"])).total_seconds() / 3600, 1),
            "note": "절체 직후 라이브 1,950,693행 → 현재. 5일 백필 복구가 아카이브로 옮긴 거래일을 다시 삽입했는지는 트랙B P0-3 소관이며, 여기서는 용량 효과만 본다.",
            "split_dropped_et_dates": cut["split_plan"]["dropped_et_dates"],
            "split_kept_et_dates": cut["split_plan"]["kept_et_dates"],
        }
    except Exception as e:
        res["us_cutover_effect"] = {"error": str(e)}
    out = f"{ART}/capacity.json"
    json.dump(res, open(out, "w"), ensure_ascii=False, indent=1)
    print("→", out)


if __name__ == "__main__":
    main()
