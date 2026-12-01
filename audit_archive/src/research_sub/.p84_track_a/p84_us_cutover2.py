#!/usr/bin/env python3
"""제84차 트랙A 1항 — US DB 운영 절체(단계 실행형).

사용
  python3 p84_us_cutover2.py build      # 백업 검증 + 라이브/아카이브 사본 생성
  python3 p84_us_cutover2.py reconcile  # 원본 대조(키·내용지문·영수증·커서·스키마)
  python3 p84_us_cutover2.py swap       # 원자 교체 + 아카이브 파트 배치 + 매니페스트
각 단계는 research/.p84_track_a/cutover/cutover_state.json 에 결과를 누적한다.
"""
import sqlite3, os, json, hashlib, time, shutil, sys, resource
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ET = timezone(timedelta(hours=-5))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
LIVE = f"{ACT}/us_1m.db"
ARCHDIR = f"{ACT}/archive"
WORK = f"{ROOT}/research/.p84_track_a/cutover"
STATE_JSON = f"{WORK}/cutover_state.json"
NEW_LIVE = f"{WORK}/live_us_1m.db"
NEW_ARCH = f"{WORK}/archive_us_1m.db"
KEEP_SESSIONS = 3
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")
os.makedirs(f"{ROOT}/.sqltmp", exist_ok=True)


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def ro(p, timeout=60):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=timeout)
    c.execute("pragma busy_timeout=30000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


def sha256_file(p, bs=1 << 22):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(bs), b""):
            h.update(b)
    return h.hexdigest()


def load():
    with open(STATE_JSON) as f:
        return json.load(f)


def save(s):
    tmp = STATE_JSON + ".tmp"
    with open(tmp, "w") as f:
        json.dump(s, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STATE_JSON)


def content_sha(con, tbl="candles_1m", where="", params=(), pref=""):
    h, n = hashlib.sha256(), 0
    for sym, ts, o, hi, lo, cl, vol in con.execute(
            f"SELECT symbol, ts_utc, open, high, low, close, volume FROM {pref}{tbl} {where} ORDER BY symbol, ts_utc", params):
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{vol:.4f}\n".encode())
        n += 1
    return h.hexdigest(), n


def in_extended_session(now_et):
    return now_et.weekday() < 5 and 4 <= now_et.hour < 20


def phase_build(s):
    log("build) 백업 검증 + 분할 사본")
    bak = s["fresh_backup"]["path"]
    b = ro(bak)
    s["fresh_backup"].update({
        "bytes": os.path.getsize(bak), "mib": round(os.path.getsize(bak) / 1048576, 2),
        "rows": b.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": b.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "receipts": b.execute("select count(*) from bar_receipts").fetchone()[0],
        "fetch_log": b.execute("select count(*) from fetch_log").fetchone()[0],
        "max_ts_kst": b.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        "quick_check": b.execute("pragma quick_check").fetchone()[0],
        "integrity_check": b.execute("pragma integrity_check").fetchone()[0],
        "sha256": sha256_file(bak),
        "rows_equal_live_at_backup": b.execute("select count(*) from candles_1m").fetchone()[0] == s["preflight"]["rows"],
    })
    t0 = time.time()
    s["fresh_backup"]["content_sha256"], _ = content_sha(b)
    s["fresh_backup"]["content_sha_seconds"] = round(time.time() - t0, 1)
    sessions = dict(b.execute("SELECT date(ts_utc-5*3600,'unixepoch') d, count(*) FROM candles_1m GROUP BY d"))
    cut_dates = sorted(sessions)[-KEEP_SESSIONS:]
    cut_utc = int(datetime.strptime(cut_dates[0], "%Y-%m-%d").replace(tzinfo=ET).timestamp())
    s["split_plan"] = {"keep_sessions": KEEP_SESSIONS, "kept_et_dates": cut_dates,
                       "cutoff_et": cut_dates[0], "cutoff_utc": cut_utc,
                       "sessions_in_backup": sessions}
    save(s)
    log(f"   backup rows={s['fresh_backup']['rows']} quick={s['fresh_backup']['quick_check']} cut={cut_dates[0]}")

    # 라이브: 최근 3세션 + 종목별 최신 봉 — 빈 DB에 스키마를 그대로 옮기고 INSERT..SELECT (VACUUM 회피)
    for p in (NEW_LIVE, NEW_ARCH):
        for ext in ("", "-journal", "-wal", "-shm"):
            if os.path.exists(p + ext):
                os.remove(p + ext)
    ddl = [r[0] for r in b.execute(
        "select sql from sqlite_master where sql is not null and name not like 'sqlite_stat%' "
        "order by case type when 'table' then 0 else 1 end, rowid")]
    s["schema_ddl"] = ddl
    t0 = time.time()
    c = sqlite3.connect(NEW_LIVE)
    c.execute("pragma journal_mode=delete"); c.execute("pragma synchronous=OFF")
    c.execute("pragma temp_store=memory"); c.execute("pragma cache_size=-200000")
    for d in ddl:
        c.execute(d)
    c.execute("ATTACH DATABASE ? AS s", (f"file:{bak}?mode=ro",))
    c.execute("CREATE TEMP TABLE lastkey AS SELECT symbol, MAX(ts_utc) ts FROM s.candles_1m GROUP BY symbol")
    c.execute("CREATE UNIQUE INDEX temp.lastkey_pk ON lastkey(symbol, ts)")
    c.execute("""INSERT INTO main.candles_1m
        SELECT c2.symbol, c2.ts_utc, c2.ts_kst, c2.open, c2.high, c2.low, c2.close, c2.volume
          FROM s.candles_1m c2 LEFT JOIN temp.lastkey k ON k.symbol=c2.symbol AND k.ts=c2.ts_utc
         WHERE c2.ts_utc >= ? OR k.symbol IS NOT NULL""", (cut_utc,))
    log(f"   live insert done {round(time.time()-t0,1)}s")
    c.execute("""INSERT INTO bar_receipts SELECT r.* FROM s.bar_receipts r
        JOIN main.candles_1m x ON x.symbol=r.symbol AND x.ts_utc=r.bar_ts""")
    c.execute("INSERT INTO fetch_log SELECT * FROM s.fetch_log")
    c.execute("UPDATE fetch_log SET candles_saved=(SELECT count(*) FROM candles_1m x WHERE x.symbol=fetch_log.symbol)")
    c.execute("DROP TABLE IF EXISTS temp.lastkey")
    c.commit()
    s["split"] = {"live": {
        "path": NEW_LIVE, "bytes": os.path.getsize(NEW_LIVE),
        "mib": round(os.path.getsize(NEW_LIVE) / 1048576, 2),
        "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
        "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
        "min_ts_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
        "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        "quick_check": c.execute("pragma quick_check").fetchone()[0],
        "seconds": round(time.time() - t0, 1)}}
    c.close()
    save(s)
    log(f"   live {s['split']['live']['mib']}MiB rows={s['split']['live']['rows']} {s['split']['live']['seconds']}s")

    # 아카이브: 나머지(= 컷오프 이전이면서 종목별 최신 봉이 아닌 것)
    t0 = time.time()
    a = sqlite3.connect(NEW_ARCH)
    a.execute("pragma journal_mode=delete"); a.execute("pragma synchronous=OFF")
    a.execute("pragma temp_store=memory"); a.execute("pragma cache_size=-200000")
    for d in ddl:
        a.execute(d)
    a.execute("ATTACH DATABASE ? AS s", (f"file:{bak}?mode=ro",))
    a.execute("CREATE TEMP TABLE lastkey AS SELECT symbol, MAX(ts_utc) ts FROM s.candles_1m GROUP BY symbol")
    a.execute("CREATE UNIQUE INDEX temp.lastkey_pk ON lastkey(symbol, ts)")
    a.execute("""INSERT INTO main.candles_1m
        SELECT c2.symbol, c2.ts_utc, c2.ts_kst, c2.open, c2.high, c2.low, c2.close, c2.volume
          FROM s.candles_1m c2 LEFT JOIN temp.lastkey k ON k.symbol=c2.symbol AND k.ts=c2.ts_utc
         WHERE c2.ts_utc < ? AND k.symbol IS NULL""", (cut_utc,))
    log(f"   archive insert done {round(time.time()-t0,1)}s")
    a.execute("""INSERT INTO bar_receipts SELECT r.* FROM s.bar_receipts r
        JOIN main.candles_1m x ON x.symbol=r.symbol AND x.ts_utc=r.bar_ts""")
    a.execute("INSERT INTO fetch_log SELECT * FROM s.fetch_log")
    a.execute("DROP TABLE IF EXISTS temp.lastkey")
    a.commit()
    s["split"]["archive"] = {
        "path": NEW_ARCH, "bytes": os.path.getsize(NEW_ARCH),
        "mib": round(os.path.getsize(NEW_ARCH) / 1048576, 2),
        "rows": a.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": a.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "receipts": a.execute("select count(*) from bar_receipts").fetchone()[0],
        "min_ts_kst": a.execute("select min(ts_kst) from candles_1m").fetchone()[0],
        "max_ts_kst": a.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        "quick_check": a.execute("pragma quick_check").fetchone()[0],
        "seconds": round(time.time() - t0, 1)}
    a.close()
    s["split"]["rows_sum_equals_backup"] = (s["split"]["live"]["rows"] + s["split"]["archive"]["rows"]
                                            == s["fresh_backup"]["rows"])
    save(s)
    log(f"   archive {s['split']['archive']['mib']}MiB rows={s['split']['archive']['rows']} "
        f"sum_ok={s['split']['rows_sum_equals_backup']}")


def phase_reconcile(s):
    log("reconcile) 원본 대조")
    bak = s["fresh_backup"]["path"]
    l = ro(NEW_LIVE)
    l.execute("ATTACH DATABASE ? AS a", (f"file:{NEW_ARCH}?mode=ro",))
    l.execute("ATTACH DATABASE ? AS s", (f"file:{bak}?mode=ro",))
    rec = {}
    one = lambda q, *p: l.execute(q, p).fetchone()[0]
    rec["keys_source"] = one("select count(*) from s.candles_1m")
    rec["keys_union"] = one("select count(*) from (select symbol,ts_utc from main.candles_1m union select symbol,ts_utc from a.candles_1m)")
    rec["overlap"] = one("select count(*) from (select symbol,ts_utc from main.candles_1m intersect select symbol,ts_utc from a.candles_1m)")
    rec["missing_from_both"] = one("""select count(*) from s.candles_1m x where
        not exists(select 1 from main.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)
        and not exists(select 1 from a.candles_1m z where z.symbol=x.symbol and z.ts_utc=x.ts_utc)""")
    rec["extra_in_live"] = one("""select count(*) from main.candles_1m x where not exists
        (select 1 from s.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)""")
    rec["extra_in_archive"] = one("""select count(*) from a.candles_1m x where not exists
        (select 1 from s.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)""")
    rec["keys_match"] = rec["keys_source"] == rec["keys_union"] and rec["overlap"] == 0 \
        and rec["missing_from_both"] == 0 and rec["extra_in_live"] == 0 and rec["extra_in_archive"] == 0
    log(f"   keys {rec['keys_match']} ({rec['keys_union']}/{rec['keys_source']}, overlap {rec['overlap']})")

    t0 = time.time()
    h, n = hashlib.sha256(), 0
    for sym, ts, o, hi, lo, cl, vol in l.execute("""SELECT symbol, ts_utc, open, high, low, close, volume FROM
            (SELECT * FROM main.candles_1m UNION ALL SELECT * FROM a.candles_1m) ORDER BY symbol, ts_utc"""):
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{vol:.4f}\n".encode())
        n += 1
    rec["content_sha_union"] = h.hexdigest()
    rec["content_sha_source"] = s["fresh_backup"]["content_sha256"]
    rec["content_match"] = rec["content_sha_union"] == rec["content_sha_source"]
    rec["content_rows"] = n
    rec["content_seconds"] = round(time.time() - t0, 1)
    log(f"   content {rec['content_match']} ({n}행, {rec['content_seconds']}s)")

    src_c = dict(l.execute("select symbol,count(*) from s.candles_1m group by symbol"))
    lc = dict(l.execute("select symbol,count(*) from main.candles_1m group by symbol"))
    ac = dict(l.execute("select symbol,count(*) from a.candles_1m group by symbol"))
    bad = [{"symbol": k, "source": v, "live": lc.get(k, 0), "archive": ac.get(k, 0)}
           for k, v in src_c.items() if lc.get(k, 0) + ac.get(k, 0) != v]
    rec["per_symbol"] = {"symbols": len(src_c), "mismatch": len(bad), "examples": bad[:5]}

    rec["receipts"] = {
        "source": one("select count(*) from s.bar_receipts"),
        "live": one("select count(*) from main.bar_receipts"),
        "archive": one("select count(*) from a.bar_receipts"),
        "overlap": one("select count(*) from (select symbol,bar_ts from main.bar_receipts intersect select symbol,bar_ts from a.bar_receipts)"),
    }
    rec["receipts"]["sum_equals_source"] = (rec["receipts"]["live"] + rec["receipts"]["archive"]
                                           == rec["receipts"]["source"]) and rec["receipts"]["overlap"] == 0
    first_src = dict(l.execute("select symbol, min(received_at) from s.bar_receipts group by symbol"))
    first_union = dict(l.execute("""select symbol, min(received_at) from (
            select symbol, received_at from main.bar_receipts union all select symbol, received_at from a.bar_receipts)
            group by symbol"""))
    rec["first_receipt"] = {"symbols": len(first_src),
                            "mismatch": sum(1 for k, v in first_src.items() if first_union.get(k) != v)}

    bad_cur = one("""select count(*) from (select symbol, max(ts_utc) m from s.candles_1m group by symbol) x
        where x.m <> (select max(ts_utc) from main.candles_1m y where y.symbol=x.symbol)""")
    rec["collector_cursor"] = {"symbols": len(src_c), "mismatch": bad_cur,
                               "fetch_log_live": one("select count(*) from fetch_log"),
                               "fetch_log_source": one("select count(*) from s.fetch_log")}

    sch = lambda pref: [tuple(r) for r in l.execute(
        f"select type,name,sql from {pref}.sqlite_master where name not like 'sqlite_stat%' order by type,name")]
    rec["schema_identical_to_backup"] = sch("main") == sch("s")
    rec["schema_objects"] = [{"type": t, "name": nm} for t, nm, _ in sch("main")]
    l.close()
    s["reconciliation"] = rec
    save(s)
    log(f"   per_symbol_mismatch={len(bad)} receipts_ok={rec['receipts']['sum_equals_source']} "
        f"first_receipt_mismatch={rec['first_receipt']['mismatch']} cursor_mismatch={bad_cur} "
        f"schema_ok={rec['schema_identical_to_backup']}")


def phase_swap(s):
    log("swap) 원자 교체")
    st = os.stat(LIVE)
    guard = {
        "live_sha_before": s["preflight"]["live_sha256"],
        "live_sha_now": sha256_file(LIVE),
        "bytes_before": s["preflight"]["bytes"],
        "bytes_now": st.st_size,
        "mtime_now": datetime.fromtimestamp(st.st_mtime, KST).isoformat(),
        "in_extended_session": in_extended_session(datetime.now(ET)),
        "journal_files": [f for f in os.listdir(ACT) if f.startswith("us_1m.db-")],
        "rows_now": None,
    }
    cg = ro(LIVE)
    guard["rows_now"] = cg.execute("select count(*) from candles_1m").fetchone()[0]
    cg.close()
    guard["unchanged_since_backup"] = (guard["live_sha_now"] == guard["live_sha_before"]
                                       and guard["bytes_now"] == guard["bytes_before"]
                                       and not guard["journal_files"])
    s["cutover_guard"] = guard
    log(f"   guard unchanged={guard['unchanged_since_backup']} session={guard['in_extended_session']}")
    if not guard["unchanged_since_backup"] or guard["in_extended_session"]:
        s["cutover"] = {"performed": False,
                        "reason": "live changed since backup" if not guard["unchanged_since_backup"] else "in extended session"}
        save(s)
        return

    precut = f"{ARCHDIR}/us_1m_precutover_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.db"
    shutil.copystat(LIVE, NEW_LIVE)
    t0 = time.time()
    os.replace(LIVE, precut)        # 원본 파일 보존(이름 이동, 바이트 그대로)
    os.replace(NEW_LIVE, LIVE)      # 새 라이브 원자 배치
    swap_s = round(time.time() - t0, 4)
    stn = os.stat(LIVE)
    c = ro(LIVE)
    post = {"performed": True, "precut_preserved": precut, "precut_bytes": os.path.getsize(precut),
            "swap_seconds": swap_s, "new_bytes": stn.st_size,
            "new_mib": round(stn.st_size / 1048576, 2), "new_sha256": sha256_file(LIVE),
            "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
            "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
            "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
            "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
            "quick_check": c.execute("pragma quick_check").fetchone()[0],
            "journal_mode": c.execute("pragma journal_mode").fetchone()[0],
            "aux_after": [f for f in os.listdir(ACT) if f.startswith("us_1m.db")],
            "rows_equal_split": None}
    post["rows_equal_split"] = post["rows"] == s["split"]["live"]["rows"]
    lim = resource.getrlimit(resource.RLIMIT_FSIZE)[0]
    post["fsize_limit_bytes"] = lim if lim > 0 else None
    post["pct_of_limit"] = round(stn.st_size / lim * 100, 2) if lim > 0 else None
    post["remaining_mib"] = round((lim - stn.st_size) / 1048576, 2) if lim > 0 else None
    c.close()
    s["cutover"] = post
    save(s)
    log(f"   교체 {post['new_mib']}MiB rows={post['rows']} quick={post['quick_check']} {swap_s}s")

    hist = f"{ARCHDIR}/us_1m_hist_pre{s['split_plan']['cutoff_et'].replace('-', '')}_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.db"
    shutil.move(NEW_ARCH, hist)
    s["archive_part"] = {"path": hist, "bytes": os.path.getsize(hist),
                         "mib": round(os.path.getsize(hist) / 1048576, 2),
                         "rows": s["split"]["archive"]["rows"], "sha256": sha256_file(hist)}
    manifest = {"kind": "us_history_manifest", "created_at": datetime.now(KST).isoformat(),
                "live": LIVE, "history_files": [hist],
                "live_rows": post["rows"], "history_rows": s["split"]["archive"]["rows"],
                "union_equals_full_backup": s["split"]["rows_sum_equals_backup"],
                "content_sha_full": s["fresh_backup"]["content_sha256"],
                "full_backup": s["fresh_backup"]["path"],
                "precutover_copy": precut,
                "note": "라이브(최근 3 ET 세션 + 종목별 최신 봉) ∪ history_files = 절체 시점 전량(겹침 0). "
                        "연구 코드는 research/us_history.py connect_us() 로 통합 조회한다."}
    mp = f"{ARCHDIR}/us_history_manifest.json"
    with open(mp + ".tmp", "w") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=1)
    os.replace(mp + ".tmp", mp)
    s["history_manifest"] = {"path": mp, "content": manifest}
    save(s)
    log(f"   아카이브 파트 {s['archive_part']['mib']}MiB 배치, 매니페스트 기록")


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else "all"
    if phase in ("build", "reconcile", "swap"):
        s = load()
        {"build": phase_build, "reconcile": phase_reconcile, "swap": phase_swap}[phase](s)
        print(json.dumps({phase: "done"}, ensure_ascii=False))


if __name__ == "__main__":
    main()
