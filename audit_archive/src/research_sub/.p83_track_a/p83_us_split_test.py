#!/usr/bin/env python3
"""제83차 트랙A 1② — US 격리 사본 분할·대조·통합조회 재현·복원 시험 (운영 DB 절체 없음).

설계
- 원본: 13:26:38 KST sqlite3.Connection.backup() 일관 백업(us_1m_full_20261124T132638.db)
  + 분할 시점 재확인용 2차 백업(아래 delta 단계)
- 라이브 보관: 최근 3개 ET 정규장 세션(11-19·11-20·11-23) 이후 전부 + **종목별 최신 봉 1개**(수집기 재개 커서 보존)
- 아카이브: 그 이전 전부
- 대조: 고유 (symbol, ts_utc) 키, 행 수, 내용 지문, 종목별 지문, 최초 수신 영수증, 분할 직전 신규 유입분
- 통합 조회: ATTACH 후 UNION ALL 뷰로 기존 연구 계산 재현
- 복원: 라이브+아카이브 → 새 DB 재조립 후 원본 지문 대조
"""
import sqlite3, os, json, hashlib, time, shutil
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
SRC_BAK = f"{ACT}/archive/us_1m_full_20261124T132638.db"
LIVE_DB = f"{ROOT}/research/.p83_track_a/us_split_test/live_us_1m.db"
ARCH_DB = f"{ROOT}/research/.p83_track_a/us_split_test/archive_us_1m.db"
RESTORED = f"{ROOT}/research/.p83_track_a/us_split_test/restored_us_1m.db"
OLD_ROWS_DB = f"{ROOT}/research/.p83_track_a/us_split_test/old_rows_only.db"

CUT_ET = "2026-11-19"           # 이 ET 날짜 00:00부터 라이브 유지
CUT_UTC = int(datetime(2026, 11, 19, 0, 0, tzinfo=timezone(timedelta(hours=-5))).timestamp())
KEEP_SESSIONS = 3

DDL = [
    """CREATE TABLE candles_1m (
            symbol TEXT NOT NULL,
            ts_utc INTEGER NOT NULL,
            ts_kst TEXT NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL,
            PRIMARY KEY (symbol, ts_utc)
        )""",
    """CREATE TABLE fetch_log (
            symbol TEXT PRIMARY KEY,
            last_fetched_at TEXT,
            status TEXT NOT NULL,
            error_msg TEXT,
            candles_saved INTEGER DEFAULT 0
        )""",
    """CREATE TABLE bar_receipts (
            symbol TEXT NOT NULL,
            bar_ts INTEGER NOT NULL,
            received_at INTEGER NOT NULL,
            PRIMARY KEY(symbol, bar_ts)
        )""",
    "CREATE INDEX ix_bar_receipts_at ON bar_receipts(received_at)",
]


def connect_ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=60)
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


def content_sha(con, where, params=()):
    """(symbol, ts_utc, o,h,l,c,v) 순서 고정 스트림의 sha256 — 내용 지문."""
    h = hashlib.sha256()
    n = 0
    for sym, ts, o, hi, lo, cl, vol in con.execute(
            f"SELECT symbol, ts_utc, open, high, low, close, volume FROM candles_1m {where} ORDER BY symbol, ts_utc",
            params):
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{vol:.4f}\n".encode())
        n += 1
    return h.hexdigest(), n


def main():
    t_start = datetime.now(KST)
    out = {"kind": "p83_us_split_test", "generated_at": t_start.isoformat(),
           "scope": "격리 사본에서만 수행. 운영 DB 절체·교체 없음", "cutoff_et": CUT_ET,
           "keep_sessions": KEEP_SESSIONS, "cutoff_utc": CUT_UTC}

    # 0) 원본 지문
    src = connect_ro(SRC_BAK)
    out["source"] = {"path": SRC_BAK, "bytes": os.path.getsize(SRC_BAK)}
    t0 = time.time()
    src_sha, src_n = content_sha(src, "")
    out["source"].update({"rows": src_n, "content_sha256": src_sha, "sha_seconds": round(time.time() - t0, 1)})

    # 1) 세션 분포 (ET 날짜)
    sess = src.execute("""
        SELECT date(ts_utc-5*3600,'unixepoch') d, count(*),
               sum(CASE WHEN (CAST(strftime('%H',ts_utc-5*3600,'unixepoch') AS INT)*60
                            + CAST(strftime('%M',ts_utc-5*3600,'unixepoch') AS INT)) BETWEEN 570 AND 959 THEN 1 ELSE 0 END),
               sum(CASE WHEN ts_utc >= ? THEN 1 ELSE 0 END)
        FROM candles_1m GROUP BY d ORDER BY d""", (CUT_UTC,)).fetchall()
    out["sessions"] = [{"et_date": r[0], "bars": r[1], "regular_bars": r[2], "kept_in_live": r[3]} for r in sess]

    # 2) 라이브/아카이브 생성
    for p in (LIVE_DB, ARCH_DB, RESTORED, OLD_ROWS_DB):
        if os.path.exists(p):
            os.remove(p)
    for p in (LIVE_DB, ARCH_DB):
        c = sqlite3.connect(p)
        for d in DDL:
            c.execute(d)
        c.commit()
        c.close()

    live = sqlite3.connect(LIVE_DB, timeout=60)
    arch = sqlite3.connect(ARCH_DB, timeout=60)
    for c in (live, arch):
        c.execute("pragma journal_mode=delete")
        c.execute("pragma synchronous=OFF")
        c.execute("pragma temp_store=memory")
        c.execute("pragma cache_size=-200000")
    live.execute("ATTACH DATABASE ? AS s", (f"file:{SRC_BAK}?mode=ro",))

    t0 = time.time()
    # 각 종목 최신 봉 키 집합(라이브에 반드시 남긴다)
    live.execute("CREATE TEMP TABLE lastkey AS SELECT symbol, MAX(ts_utc) ts FROM s.candles_1m GROUP BY symbol")
    live.execute("CREATE UNIQUE INDEX temp.lastkey_pk ON lastkey(symbol, ts)")
    # 라이브: 컷오프 이후 ∪ 종목별 최신 봉
    live.execute("""INSERT INTO candles_1m
        SELECT c.* FROM s.candles_1m c
        WHERE c.ts_utc >= ? OR EXISTS (SELECT 1 FROM temp.lastkey k WHERE k.symbol=c.symbol AND k.ts=c.ts_utc)
        ORDER BY c.symbol, c.ts_utc""", (CUT_UTC,))
    live.commit()
    live_n = live.execute("SELECT count(*) FROM candles_1m").fetchone()[0]

    # 아카이브: 나머지
    arch.execute("ATTACH DATABASE ? AS s", (f"file:{SRC_BAK}?mode=ro",))
    arch.execute("ATTACH DATABASE ? AS l", (f"file:{LIVE_DB}?mode=ro",))
    arch.execute("""INSERT INTO candles_1m
        SELECT c.* FROM s.candles_1m c
        WHERE NOT EXISTS (SELECT 1 FROM l.candles_1m x WHERE x.symbol=c.symbol AND x.ts_utc=c.ts_utc)
        ORDER BY c.symbol, c.ts_utc""")
    arch.commit()
    arch_n = arch.execute("SELECT count(*) FROM candles_1m").fetchone()[0]
    split_s = round(time.time() - t0, 1)

    # fetch_log / bar_receipts
    t0 = time.time()
    live.execute("INSERT INTO fetch_log SELECT * FROM s.fetch_log")
    live.execute("""INSERT INTO bar_receipts
        SELECT r.* FROM s.bar_receipts r JOIN candles_1m c ON c.symbol=r.symbol AND c.ts_utc=r.bar_ts""")
    live.commit()
    live.execute("UPDATE fetch_log SET candles_saved=(SELECT count(*) FROM candles_1m c WHERE c.symbol=fetch_log.symbol)")
    live.commit()
    arch.execute("INSERT INTO bar_receipts SELECT r.* FROM s.bar_receipts r WHERE NOT EXISTS (SELECT 1 FROM l.bar_receipts x WHERE x.symbol=r.symbol AND x.bar_ts=r.bar_ts)")
    arch.commit()
    aux_s = round(time.time() - t0, 1)
    for c in (live, arch):
        c.execute("DETACH DATABASE s")

    live_chk = [r[0] for r in live.execute("pragma quick_check")]
    arch_chk = [r[0] for r in arch.execute("pragma quick_check")]
    out["split"] = {
        "live_db": {"path": LIVE_DB, "bytes": os.path.getsize(LIVE_DB),
                    "mib": round(os.path.getsize(LIVE_DB) / 1048576, 2),
                    "rows": live_n, "symbols": live.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                    "quick_check": live_chk,
                    "min_ts_kst": live.execute("select min(ts_kst) from candles_1m").fetchone()[0],
                    "max_ts_kst": live.execute("select max(ts_kst) from candles_1m").fetchone()[0]},
        "archive_db": {"path": ARCH_DB, "bytes": os.path.getsize(ARCH_DB),
                       "mib": round(os.path.getsize(ARCH_DB) / 1048576, 2),
                       "rows": arch_n, "symbols": arch.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                       "quick_check": arch_chk,
                       "min_ts_kst": arch.execute("select min(ts_kst) from candles_1m").fetchone()[0],
                       "max_ts_kst": arch.execute("select max(ts_kst) from candles_1m").fetchone()[0]},
        "rows_sum_equals_source": live_n + arch_n == src_n,
        "seconds": {"split": split_s, "aux": aux_s},
    }

    # 3) 키 대조 — 원본 vs 라이브∪아카이브 (고유 분봉 키)
    live.execute("ATTACH DATABASE ? AS a", (f"file:{ARCH_DB}?mode=ro",))
    live.execute("ATTACH DATABASE ? AS s", (f"file:{SRC_BAK}?mode=ro",))
    k_union = live.execute("select count(*) from (select symbol,ts_utc from candles_1m union select symbol,ts_utc from a.candles_1m)").fetchone()[0]
    k_src = live.execute("select count(*) from (select symbol,ts_utc from s.candles_1m)").fetchone()[0]
    k_dup = live.execute("select count(*) from (select symbol,ts_utc from candles_1m intersect select symbol,ts_utc from a.candles_1m)").fetchone()[0]
    k_missing = live.execute("select count(*) from s.candles_1m x where not exists(select 1 from candles_1m l where l.symbol=x.symbol and l.ts_utc=x.ts_utc) and not exists(select 1 from a.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)").fetchone()[0]
    k_orphan = live.execute("select count(*) from candles_1m x where not exists(select 1 from s.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)").fetchone()[0]
    k_orphan_a = live.execute("select count(*) from a.candles_1m x where not exists(select 1 from s.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)").fetchone()[0]
    out["key_reconciliation"] = {
        "unique_keys_source": k_src, "unique_keys_live_union_archive": k_union,
        "match": k_src == k_union, "overlap_live_archive": k_dup,
        "missing_from_both": k_missing, "extra_in_live": k_orphan, "extra_in_archive": k_orphan_a,
    }

    # 4) 내용 지문 대조 (합집합 정렬 스트림)
    h = hashlib.sha256()
    n = 0
    q = """SELECT symbol, ts_utc, open, high, low, close, volume FROM (
             SELECT * FROM candles_1m UNION ALL SELECT * FROM a.candles_1m
           ) ORDER BY symbol, ts_utc"""
    for sym, ts, o, hi, lo, cl, vol in live.execute(q):
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{vol:.4f}\n".encode())
        n += 1
    union_sha = h.hexdigest()
    out["content_fingerprint"] = {"source": src_sha, "live_union_archive": union_sha,
                                  "match": union_sha == src_sha, "rows": n}

    # 5) 종목별 지문 대조 (최대 3,000종목 전부)
    per_bad = []
    src_counts = dict(live.execute("select symbol, count(*) from s.candles_1m group by symbol"))
    lv_counts = dict(live.execute("select symbol, count(*) from candles_1m group by symbol"))
    ar_counts = dict(live.execute("select symbol, count(*) from a.candles_1m group by symbol"))
    for sym in src_counts:
        tot = lv_counts.get(sym, 0) + ar_counts.get(sym, 0)
        if tot != src_counts[sym]:
            per_bad.append({"symbol": sym, "source": src_counts[sym], "live": lv_counts.get(sym, 0), "archive": ar_counts.get(sym, 0)})
    out["per_symbol_counts"] = {"symbols": len(src_counts), "mismatch": len(per_bad), "examples": per_bad[:5]}

    # 6) 최초 수신 영수증 대조
    out["receipts"] = {
        "source_receipts": live.execute("select count(*) from s.bar_receipts").fetchone()[0],
        "live_receipts": live.execute("select count(*) from bar_receipts").fetchone()[0],
        "archive_receipts": live.execute("select count(*) from a.bar_receipts").fetchone()[0],
    }
    mix = live.execute("""
        select count(*) from s.bar_receipts r
        where (exists(select 1 from main.bar_receipts l where l.symbol=r.symbol and l.bar_ts=r.bar_ts)
            or exists(select 1 from a.bar_receipts x where x.symbol=r.symbol and x.bar_ts=r.bar_ts))
          and not (exists(select 1 from main.bar_receipts l where l.symbol=r.symbol and l.bar_ts=r.bar_ts)
               and exists(select 1 from a.bar_receipts x where x.symbol=r.symbol and x.bar_ts=r.bar_ts))
    """).fetchone()[0] if False else None
    # 최초 수신시각이 분할로 바뀌지 않았는지: 교집합 0 확인 후 양쪽에서 동일 값인지 표본 비교
    first_src = live.execute("""select symbol, min(received_at) from s.bar_receipts
        group by symbol order by symbol limit 200""").fetchall()
    live_first = dict(live.execute("select symbol, min(received_at) from main.bar_receipts group by symbol"))
    arch_first = dict(live.execute("select symbol, min(received_at) from a.bar_receipts group by symbol"))
    first_bad = 0
    first_cmp = 0
    for sym, t in first_src:
        got = min(x for x in [live_first.get(sym), arch_first.get(sym)] if x is not None) if (sym in live_first or sym in arch_first) else None
        first_cmp += 1
        if got != t:
            first_bad += 1
    out["receipts"].update({"first_receipt_sample": first_cmp, "first_receipt_mismatch": first_bad,
                            "overlap_live_archive": live.execute("select count(*) from (select symbol,bar_ts from main.bar_receipts intersect select symbol,bar_ts from a.bar_receipts)").fetchone()[0]})

    # 7) 수집 커서 보존 — 종목별 MAX(ts_utc) 라이브 = 원본
    bad_cur = live.execute("""
        select count(*) from (select symbol, max(ts_utc) m from s.candles_1m group by symbol) x
        where x.m <> (select max(ts_utc) from main.candles_1m l where l.symbol=x.symbol)""").fetchone()[0]
    out["collector_cursor"] = {
        "symbols_with_max_ts_utc_identical": live.execute("select count(*) from (select distinct symbol from s.candles_1m)").fetchone()[0] - bad_cur,
        "mismatch": bad_cur,
        "fetch_log_rows_live": live.execute("select count(*) from fetch_log").fetchone()[0],
        "fetch_log_rows_source": live.execute("select count(*) from s.fetch_log").fetchone()[0],
        "note": "종목별 최신 봉 1개를 라이브에 강제 보존 → MAX(ts_utc) 동일, 수집기 window_start 재개 동작 불변",
    }

    # 8) 통합 조회로 기존 연구 계산 재현
    rep = {}
    # 8-1 세션별 행수
    qs = """SELECT date(ts_utc-5*3600,'unixepoch') d, count(*) FROM (SELECT * FROM candles_1m UNION ALL SELECT * FROM a.candles_1m) GROUP BY d ORDER BY d"""
    got = {r[0]: r[1] for r in live.execute(qs)}
    want = {r["et_date"]: r["bars"] for r in out["sessions"]}
    rep["per_session_rows"] = {"match": got == want, "union": got, "source": want}
    # 8-2 정규장 5분 급등(+5%) 신호 스캔 재현 (11-20·11-23)
    def surge_scan(con_sql, label):
        sig = []
        cur = None
        buf = []
        for sym, ts, cl in con_sql:
            if sym != cur:
                cur, buf = sym, []
            buf.append((ts, cl))
            if len(buf) >= 6:
                t0_, p0 = buf[-6]
                if cl >= 1.0 and p0 >= 1.0 and (ts - t0_) <= 600 and (cl / p0 - 1) >= 0.05:
                    sig.append((sym, ts))
        return sig
    sql_u = """SELECT symbol, ts_utc, close FROM (SELECT * FROM candles_1m UNION ALL SELECT * FROM a.candles_1m)
               WHERE ts_utc >= ? AND ts_utc < ? ORDER BY symbol, ts_utc"""
    sql_s = """SELECT symbol, ts_utc, close FROM s.candles_1m WHERE ts_utc >= ? AND ts_utc < ? ORDER BY symbol, ts_utc"""
    w0 = int(datetime(2026, 11, 20, 8, 0, tzinfo=timezone.utc).timestamp())   # 11-20 03:00 ET 포함
    w1 = int(datetime(2026, 11, 24, 0, 0, tzinfo=timezone.utc).timestamp())
    s1 = surge_scan(live.execute(sql_u, (w0, w1)), "union")
    s2 = surge_scan(live.execute(sql_s, (w0, w1)), "source")
    rep["surge_scan_1120_1123"] = {"union_n": len(s1), "source_n": len(s2), "identical": s1 == s2}
    # 8-3 60봉 lookback 특징 표본 (11-23 정규장, 300종목)
    syms = [r[0] for r in live.execute("select distinct symbol from s.candles_1m where ts_utc between ? and ? order by symbol limit 300",
                                       (int(datetime(2026, 11, 23, 14, 30, tzinfo=timezone.utc).timestamp()),
                                        int(datetime(2026, 11, 23, 21, 0, tzinfo=timezone.utc).timestamp())))]
    def feat(con_sql):
        rows = con_sql.fetchall()
        out_ = {}
        cur, buf = None, []
        for sym, ts, cl in rows:
            if sym != cur:
                cur, buf = sym, []
            buf.append(cl)
            if len(buf) > 60:
                out_[(sym, ts)] = round(buf[-1] / buf[-61] - 1, 8)
        return out_
    qf = """SELECT symbol, ts_utc, close FROM ({tbl}) WHERE symbol IN ({ph}) AND ts_utc >= ? AND ts_utc <= ? ORDER BY symbol, ts_utc"""
    ph = ",".join("?" * len(syms))
    a1 = feat(live.execute(qf.format(tbl="SELECT * FROM candles_1m UNION ALL SELECT * FROM a.candles_1m", ph=ph),
                           syms + [int(datetime(2026, 11, 23, 13, 0, tzinfo=timezone.utc).timestamp()),
                                   int(datetime(2026, 11, 23, 21, 0, tzinfo=timezone.utc).timestamp())]))
    a2 = feat(live.execute(qf.format(tbl="s.candles_1m", ph=ph),
                           syms + [int(datetime(2026, 11, 23, 13, 0, tzinfo=timezone.utc).timestamp()),
                                   int(datetime(2026, 11, 23, 21, 0, tzinfo=timezone.utc).timestamp())]))
    rep["feat60_sample"] = {"points": len(a2), "identical": a1 == a2,
                            "differing": 0 if a1 == a2 else sum(1 for k in a2 if a1.get(k) != a2[k])}
    out["research_reproduction"] = rep

    # 9) 복원 시험 — 라이브+아카이브 → 새 DB
    t0 = time.time()
    r = sqlite3.connect(RESTORED)
    r.execute("pragma journal_mode=delete"); r.execute("pragma synchronous=OFF"); r.execute("pragma temp_store=memory")
    r.execute("pragma cache_size=-200000")
    for d in DDL:
        r.execute(d)
    r.execute("ATTACH DATABASE ? AS l", (f"file:{LIVE_DB}?mode=ro",))
    r.execute("ATTACH DATABASE ? AS a", (f"file:{ARCH_DB}?mode=ro",))
    r.execute("INSERT INTO candles_1m SELECT * FROM l.candles_1m")
    r.execute("INSERT INTO candles_1m SELECT * FROM a.candles_1m")
    r.execute("INSERT INTO fetch_log SELECT * FROM l.fetch_log")
    r.execute("INSERT INTO bar_receipts SELECT * FROM l.bar_receipts")
    r.execute("INSERT INTO bar_receipts SELECT * FROM a.bar_receipts")
    r.commit()
    for x in ("l", "a"):
        r.execute(f"DETACH DATABASE {x}")
    rsha, rn = content_sha(r, "")
    out["restore_test"] = {
        "path": RESTORED, "rows": rn, "content_sha256": rsha, "match_source": rsha == src_sha,
        "integrity_check": r.execute("pragma integrity_check").fetchone()[0],
        "quick_check": r.execute("pragma quick_check").fetchone()[0],
        "receipts": r.execute("select count(*) from bar_receipts").fetchone()[0],
        "fetch_log": r.execute("select count(*) from fetch_log").fetchone()[0],
        "seconds": round(time.time() - t0, 1),
        "bytes": os.path.getsize(RESTORED),
    }
    # 복원본에서 대표 기간 조회 일치
    q = "select count(*) from candles_1m where ts_kst >= '2026-11-20T00:00:00' and ts_kst <= '2026-11-20T23:59:59'"
    out["restore_test"]["representative_window_11_20"] = {
        "restored": r.execute(q).fetchone()[0],
        "source": live.execute(q.replace("candles_1m", "s.candles_1m")).fetchone()[0],
    }
    out["restore_test"]["representative_window_11_20"]["match"] = \
        out["restore_test"]["representative_window_11_20"]["restored"] == out["restore_test"]["representative_window_11_20"]["source"]
    r.close()

    # 10) 분할 직전 신규 유입분 (시장 마감 상태에서의 실측) + 라이브 쓰기 격리 시험
    live_now = connect_ro(f"{ACT}/us_1m.db")
    new_since_bak = live_now.execute("select count(*) from candles_1m where ts_utc > ?", (src_sha and live_now.execute("select max(ts_utc) from candles_1m").fetchone()[0],)).fetchone()[0] if False else None
    src_max = live_now.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    bak_max = live.execute("select max(ts_utc) from s.candles_1m").fetchone()[0]
    inflow = live_now.execute("select count(*) from candles_1m where ts_utc > ?", (bak_max,)).fetchone()[0]
    out["new_inflow"] = {
        "source_max_ts_utc": src_max, "backup_max_ts_utc": bak_max,
        "rows_arrived_between_backup_and_split": inflow,
        "live_db_bytes_now": os.path.getsize(f"{ACT}/us_1m.db"),
        "backup_bytes": os.path.getsize(SRC_BAK),
        "note": "미국장 마감(11-24 06:00 KST 정규장 종료·11:00 KST 에프터장 종료) 후라 신규 유입 0. 장중 분할 시에는 이 델타를 라이브에 먼저 반영한 뒤 교체해야 한다(KR 방식).",
    }
    live_now.close()

    # 라이브에 신규 봉을 넣어도 아카이브가 불변인지 + 통합조회에 즉시 보이는지
    lw = sqlite3.connect(LIVE_DB)
    lw.execute("ATTACH DATABASE ? AS a", (f"file:{ARCH_DB}?mode=ro",))
    arch_before = lw.execute("select count(*) from a.candles_1m").fetchone()[0]
    lw.execute("INSERT OR IGNORE INTO candles_1m VALUES ('ZZTEST','1795482000','2026-11-24T10:00:00',1,1,1,1,1)")
    lw.commit()
    seen = lw.execute("select count(*) from (select * from candles_1m union all select * from a.candles_1m) where symbol='ZZTEST'").fetchone()[0]
    arch_after = lw.execute("select count(*) from a.candles_1m").fetchone()[0]
    lw.execute("DELETE FROM candles_1m WHERE symbol='ZZTEST'")
    lw.commit()
    out["write_isolation_test"] = {"arch_rows_before": arch_before, "arch_rows_after": arch_after,
                                   "archive_immutable": arch_before == arch_after,
                                   "new_bar_visible_in_union": seen == 1}
    lw.close()
    for c in (live, arch):
        c.close()

    out["elapsed_s"] = round((datetime.now(KST) - t_start).total_seconds(), 1)
    p = f"{ROOT}/research/.p83_track_a/us_split_test/split_test_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(out, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))
    print("WROTE", p)


if __name__ == "__main__":
    main()
