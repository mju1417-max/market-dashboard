#!/usr/bin/env python3
"""제84차 트랙A 1항 — US DB 운영 절체(실행).

흐름
 0) 프리플라이트: 안전 창(장외) 확인·크기·저널·행수·세션 증가량·파일 상한·디스크
 1) 제83차 아카이브 검증(sha256·integrity·행수)과 그 이후 늘어난 델타
 2) 최신 일관 백업(Connection.backup(), 라이브는 mode=ro)
 3) 라이브(최근 3개 ET 세션 + 종목별 최신 봉 1개)/아카이브(나머지) 사본 생성 — 작업 폴더
 4) 원본 대조: 키·내용지문·종목별 행수·최초 수신 영수증·수집 커서
 5) 절체: 프리컷 사본 보존 → os.replace 원자 교체 → 무결성 재확인
 6) 연구 통합 조회 검증 + 복원 시험

경계: 라이브는 mode=ro 로만 읽는다. 쓰기는 새로 만든 사본(작업 폴더)에서만.
      절체 순간에만 os.replace 1회.
"""
import sqlite3, os, json, hashlib, time, shutil, resource
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ET = timezone(timedelta(hours=-5))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
LIVE = f"{ACT}/us_1m.db"
ARCHDIR = f"{ACT}/archive"
B83 = f"{ARCHDIR}/us_1m_full_20261124T132638.db"
B83_SHA = "d1455fc331eb962cad5b97305b535487539607677b4339e9080b5d9562f5981d"
WORK = f"{ROOT}/research/.p84_track_a/cutover"
NEW_LIVE = f"{WORK}/live_us_1m.db"
NEW_ARCH = f"{WORK}/archive_us_1m.db"
RESTORED = f"{WORK}/restored_us_1m.db"
KEEP_SESSIONS = 3
TS = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
STATE_JSON = f"{WORK}/cutover_state.json"
OUT = {}


def dump_state():
    os.makedirs(WORK, exist_ok=True)
    tmp = STATE_JSON + ".tmp"
    with open(tmp, "w") as f:
        json.dump(OUT, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STATE_JSON)


def log(msg):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {msg}", flush=True)


def ro(p, timeout=60):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=timeout)
    c.execute("pragma busy_timeout=30000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


def sha256_file(p, bufsize=1 << 22):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while True:
            b = f.read(bufsize)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def content_sha(con, cols="symbol, ts_utc, open, high, low, close, volume", tbl="candles_1m", where="", params=()):
    h = hashlib.sha256()
    n = 0
    q = f"SELECT {cols} FROM {tbl} {where} ORDER BY symbol, ts_utc"
    for sym, ts, o, hi, lo, cl, vol in con.execute(q, params):
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{vol:.4f}\n".encode())
        n += 1
    return h.hexdigest(), n


def et_date_dist(con, tbl="candles_1m"):
    return {r[0]: r[1] for r in con.execute(
        f"SELECT date(ts_utc-5*3600,'unixepoch') d, count(*) FROM {tbl} GROUP BY d ORDER BY d")}


def in_extended_session(now_et):
    """프리 04:00~정규 09:30~16:00~에프터 20:00 ET, 평일만(공휴일 미반영 = 보수적)."""
    if now_et.weekday() >= 5:
        return False
    h = now_et.hour
    return 4 <= h < 20


def main():
    t_start = datetime.now(KST)
    os.makedirs(WORK, exist_ok=True)
    OUT.update({"kind": "p84_us_cutover", "started_at": t_start.isoformat(), "work_dir": WORK})
    log("0) 프리플라이트")

    # ---------- 0) 프리플라이트 ----------
    st = os.stat(LIVE)
    fsize_soft = resource.getrlimit(resource.RLIMIT_FSIZE)[0]
    pre = {
        "now_kst": datetime.now(KST).isoformat(),
        "now_et": datetime.now(ET).isoformat(),
        "et_weekday": datetime.now(ET).weekday(),
        "in_extended_session": in_extended_session(datetime.now(ET)),
        "live_path": LIVE,
        "bytes": st.st_size,
        "mib": round(st.st_size / 1048576, 2),
        "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(),
        "aux_files": [f for f in os.listdir(ACT) if f.startswith("us_1m.db")],
        "fsize_limit_bytes": fsize_soft if fsize_soft > 0 else None,
        "df_avail_gb": round(shutil.disk_usage(ROOT).free / 1e9, 1),
        "live_sha256": sha256_file(LIVE),
    }
    lv = ro(LIVE)
    pre["journal_mode"] = lv.execute("pragma journal_mode").fetchone()[0]
    pre["page_size"], pre["page_count"], pre["freelist"] = (
        lv.execute("pragma page_size").fetchone()[0],
        lv.execute("pragma page_count").fetchone()[0],
        lv.execute("pragma freelist_count").fetchone()[0])
    pre["rows"] = lv.execute("select count(*) from candles_1m").fetchone()[0]
    pre["symbols"] = lv.execute("select count(distinct symbol) from candles_1m").fetchone()[0]
    pre["max_ts_utc"] = lv.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    pre["max_ts_kst"] = lv.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    pre["receipts"] = lv.execute("select count(*) from bar_receipts").fetchone()[0]
    pre["fetch_log"] = lv.execute("select count(*) from fetch_log").fetchone()[0]
    pre["partial_ts_rows"] = lv.execute("select count(*) from candles_1m where ts_utc%60<>0").fetchone()[0]
    pre["quick_check"] = lv.execute("pragma quick_check").fetchone()[0]
    pre["et_sessions"] = et_date_dist(lv)
    # 세션별 정규장 봉
    reg = dict(lv.execute("""SELECT date(ts_utc-5*3600,'unixepoch') d, count(*) FROM candles_1m
        WHERE (CAST(strftime('%H',ts_utc-5*3600,'unixepoch') AS INT)*60+CAST(strftime('%M',ts_utc-5*3600,'unixepoch') AS INT)) BETWEEN 570 AND 959
        GROUP BY d"""))
    sess_rows = sorted(pre["et_sessions"].items())
    bytes_per_row = st.st_size / pre["rows"] if pre["rows"] else 0
    pre["regular_bars"] = reg
    pre["recent_sessions"] = [{"et_date": d, "bars": n, "regular": reg.get(d, 0),
                               "est_mib": round(n * bytes_per_row / 1048576, 2)} for d, n in sess_rows[-4:]]
    pre["bytes_per_row"] = round(bytes_per_row, 2)
    pre["pct_of_limit"] = round(st.st_size / fsize_soft * 100, 2) if fsize_soft else None
    pre["remaining_mib"] = round((fsize_soft - st.st_size) / 1048576, 2) if fsize_soft else None
    if sess_rows:
        last_n = sess_rows[-1][1]
        pre["sessions_until_limit"] = round((fsize_soft - st.st_size) / (last_n * bytes_per_row), 2) if fsize_soft else None
    OUT["preflight"] = pre
    log(f"   live {pre['mib']}MiB / {pre['rows']}행 / 세션 {len(pre['et_sessions'])}개 / 장외={not pre['in_extended_session']}")

    # ---------- 1) 83차 아카이브 검증 ----------
    log("1) 제83차 아카이브 검증")
    a = {"path": B83, "exists": os.path.exists(B83)}
    if a["exists"]:
        a["bytes"] = os.path.getsize(B83)
        a["sha256"] = sha256_file(B83)
        a["sha256_matches_83rd_report"] = a["sha256"] == B83_SHA
        ac = ro(B83)
        a["rows"] = ac.execute("select count(*) from candles_1m").fetchone()[0]
        a["receipts"] = ac.execute("select count(*) from bar_receipts").fetchone()[0]
        a["fetch_log"] = ac.execute("select count(*) from fetch_log").fetchone()[0]
        a["max_ts_utc"] = ac.execute("select max(ts_utc) from candles_1m").fetchone()[0]
        a["integrity_check"] = ac.execute("pragma integrity_check").fetchone()[0]
        a["quick_check"] = ac.execute("pragma quick_check").fetchone()[0]
        ac.close()
        a["rows_equal_live_now"] = a["rows"] == pre["rows"]
        a["delta_rows_since_83rd_archive"] = pre["rows"] - a["rows"]
    OUT["archive_83rd"] = a
    log(f"   rows={a.get('rows')} sha_ok={a.get('sha256_matches_83rd_report')} delta={a.get('delta_rows_since_83rd_archive')}")

    # ---------- 2) 최신 일관 백업 ----------
    log("2) 최신 일관 백업(Connection.backup)")
    new_bak = f"{ARCHDIR}/us_1m_full_{TS}.db"
    t0 = time.time()
    dst = sqlite3.connect(new_bak)
    lv.backup(dst, pages=4096)
    dst.execute("pragma journal_mode=delete")
    dst.close()
    bak = {"path": new_bak, "bytes": os.path.getsize(new_bak),
           "mib": round(os.path.getsize(new_bak) / 1048576, 2),
           "seconds": round(time.time() - t0, 2)}
    b = ro(new_bak)
    bak["rows"] = b.execute("select count(*) from candles_1m").fetchone()[0]
    bak["symbols"] = b.execute("select count(distinct symbol) from candles_1m").fetchone()[0]
    bak["receipts"] = b.execute("select count(*) from bar_receipts").fetchone()[0]
    bak["fetch_log"] = b.execute("select count(*) from fetch_log").fetchone()[0]
    bak["max_ts_utc"] = b.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    bak["integrity_check"] = b.execute("pragma integrity_check").fetchone()[0]
    bak["sha256"] = sha256_file(new_bak)
    t0 = time.time()
    bak["content_sha256"], _ = content_sha(b)
    bak["content_sha_seconds"] = round(time.time() - t0, 1)
    bak["rows_equal_live"] = bak["rows"] == pre["rows"]
    OUT["fresh_backup"] = bak
    log(f"   {bak['mib']}MiB {bak['seconds']}s rows={bak['rows']} integrity={bak['integrity_check']}")

    # ---------- 3) 분할 사본 생성 ----------
    log("3) 라이브/아카이브 사본 생성")
    cut_dates = sorted(et_date_dist(b).keys())[-KEEP_SESSIONS:]
    cut_et = datetime.strptime(cut_dates[0], "%Y-%m-%d").replace(tzinfo=ET)
    CUT_UTC = int(cut_et.timestamp())
    OUT["split_plan"] = {"keep_sessions": KEEP_SESSIONS, "kept_et_dates": cut_dates,
                         "cutoff_et": cut_dates[0], "cutoff_utc": CUT_UTC}

    for p in (NEW_LIVE, NEW_ARCH, RESTORED):
        if os.path.exists(p):
            os.remove(p)
    t0 = time.time()
    shutil.copyfile(new_bak, NEW_LIVE)
    con = sqlite3.connect(NEW_LIVE)
    con.execute("pragma journal_mode=delete")
    con.execute("pragma synchronous=OFF")
    con.execute("pragma temp_store=memory")
    con.execute("pragma cache_size=-200000")
    con.execute("CREATE TEMP TABLE keep AS SELECT symbol, MAX(ts_utc) ts FROM candles_1m GROUP BY symbol")
    con.execute("CREATE UNIQUE INDEX temp.keep_pk ON keep(symbol, ts)")
    con.execute("""DELETE FROM candles_1m WHERE ts_utc < ?
        AND NOT EXISTS (SELECT 1 FROM temp.keep k WHERE k.symbol=candles_1m.symbol AND k.ts=candles_1m.ts_utc)""", (CUT_UTC,))
    con.execute("""DELETE FROM bar_receipts WHERE NOT EXISTS
        (SELECT 1 FROM candles_1m c WHERE c.symbol=bar_receipts.symbol AND c.ts_utc=bar_receipts.bar_ts)""")
    con.execute("""UPDATE fetch_log SET candles_saved=(SELECT count(*) FROM candles_1m c WHERE c.symbol=fetch_log.symbol)""")
    con.commit()
    con.execute("VACUUM")
    con.commit()
    live_n = con.execute("select count(*) from candles_1m").fetchone()[0]
    lv_meta = {"path": NEW_LIVE, "bytes": os.path.getsize(NEW_LIVE),
               "mib": round(os.path.getsize(NEW_LIVE) / 1048576, 2), "rows": live_n,
               "symbols": con.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
               "receipts": con.execute("select count(*) from bar_receipts").fetchone()[0],
               "fetch_log": con.execute("select count(*) from fetch_log").fetchone()[0],
               "min_ts_kst": con.execute("select min(ts_kst) from candles_1m").fetchone()[0],
               "max_ts_kst": con.execute("select max(ts_kst) from candles_1m").fetchone()[0],
               "quick_check": con.execute("pragma quick_check").fetchone()[0]}
    con.close()
    live_s = round(time.time() - t0, 1)

    t0 = time.time()
    shutil.copyfile(new_bak, NEW_ARCH)
    ac2 = sqlite3.connect(NEW_ARCH)
    ac2.execute("pragma journal_mode=delete")
    ac2.execute("pragma synchronous=OFF")
    ac2.execute("pragma temp_store=memory")
    ac2.execute("pragma cache_size=-200000")
    ac2.execute("ATTACH DATABASE ? AS l", (f"file:{NEW_LIVE}?mode=ro",))
    ac2.execute("""DELETE FROM candles_1m WHERE EXISTS
        (SELECT 1 FROM l.candles_1m x WHERE x.symbol=candles_1m.symbol AND x.ts_utc=candles_1m.ts_utc)""")
    ac2.execute("""DELETE FROM bar_receipts WHERE NOT EXISTS
        (SELECT 1 FROM candles_1m c WHERE c.symbol=bar_receipts.symbol AND c.ts_utc=bar_receipts.bar_ts)""")
    ac2.commit()
    ac2.execute("DETACH DATABASE l")
    ac2.execute("VACUUM")
    ac2.commit()
    arch_n = ac2.execute("select count(*) from candles_1m").fetchone()[0]
    arch_meta = {"path": NEW_ARCH, "bytes": os.path.getsize(NEW_ARCH),
                 "mib": round(os.path.getsize(NEW_ARCH) / 1048576, 2), "rows": arch_n,
                 "symbols": ac2.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                 "receipts": ac2.execute("select count(*) from bar_receipts").fetchone()[0],
                 "min_ts_kst": ac2.execute("select min(ts_kst) from candles_1m").fetchone()[0],
                 "max_ts_kst": ac2.execute("select max(ts_kst) from candles_1m").fetchone()[0],
                 "quick_check": ac2.execute("pragma quick_check").fetchone()[0]}
    ac2.close()
    arch_s = round(time.time() - t0, 1)
    OUT["split"] = {"live": lv_meta, "archive": arch_meta,
                    "seconds": {"live": live_s, "archive": arch_s},
                    "rows_sum_equals_backup": live_n + arch_n == bak["rows"]}
    log(f"   live {lv_meta['mib']}MiB/{live_n}행, archive {arch_meta['mib']}MiB/{arch_n}행, 합={live_n+arch_n}/{bak['rows']}")

    # ---------- 4) 원본 대조 ----------
    log("4) 원본 대조")
    l = ro(NEW_LIVE)
    l.execute("ATTACH DATABASE ? AS a", (f"file:{NEW_ARCH}?mode=ro",))
    l.execute("ATTACH DATABASE ? AS s", (f"file:{new_bak}?mode=ro",))
    rec = {}
    rec["keys_source"] = l.execute("select count(*) from s.candles_1m").fetchone()[0]
    rec["keys_live_union_archive"] = l.execute(
        "select count(*) from (select symbol,ts_utc from main.candles_1m union select symbol,ts_utc from a.candles_1m)").fetchone()[0]
    rec["overlap_live_archive"] = l.execute(
        "select count(*) from (select symbol,ts_utc from main.candles_1m intersect select symbol,ts_utc from a.candles_1m)").fetchone()[0]
    rec["missing_from_both"] = l.execute("""select count(*) from s.candles_1m x where
        not exists(select 1 from main.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)
        and not exists(select 1 from a.candles_1m z where z.symbol=x.symbol and z.ts_utc=x.ts_utc)""").fetchone()[0]
    rec["extra_in_live"] = l.execute("""select count(*) from main.candles_1m x where
        not exists(select 1 from s.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)""").fetchone()[0]
    rec["extra_in_archive"] = l.execute("""select count(*) from a.candles_1m x where
        not exists(select 1 from s.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)""").fetchone()[0]
    rec["keys_match"] = rec["keys_source"] == rec["keys_live_union_archive"]

    # 내용 지문
    h = hashlib.sha256()
    n = 0
    for sym, ts, o, hi, lo, cl, vol in l.execute("""SELECT symbol, ts_utc, open, high, low, close, volume FROM
            (SELECT * FROM main.candles_1m UNION ALL SELECT * FROM a.candles_1m) ORDER BY symbol, ts_utc"""):
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{vol:.4f}\n".encode())
        n += 1
    rec["content_sha_union"] = h.hexdigest()
    rec["content_sha_source"] = bak["content_sha256"]
    rec["content_match"] = rec["content_sha_union"] == rec["content_sha_source"]
    rec["content_rows"] = n

    # 종목별 행수
    src_c = dict(l.execute("select symbol,count(*) from s.candles_1m group by symbol"))
    lc = dict(l.execute("select symbol,count(*) from main.candles_1m group by symbol"))
    acc = dict(l.execute("select symbol,count(*) from a.candles_1m group by symbol"))
    bad = [{"symbol": k, "source": v, "live": lc.get(k, 0), "archive": acc.get(k, 0)}
           for k, v in src_c.items() if lc.get(k, 0) + acc.get(k, 0) != v]
    rec["per_symbol"] = {"symbols": len(src_c), "mismatch": len(bad), "examples": bad[:5]}

    # 영수증
    rec["receipts"] = {
        "source": l.execute("select count(*) from s.bar_receipts").fetchone()[0],
        "live": l.execute("select count(*) from main.bar_receipts").fetchone()[0],
        "archive": l.execute("select count(*) from a.bar_receipts").fetchone()[0],
        "overlap": l.execute("""select count(*) from (select symbol,bar_ts from main.bar_receipts
             intersect select symbol,bar_ts from a.bar_receipts)""").fetchone()[0],
    }
    rec["receipts"]["sum_equals_source"] = (rec["receipts"]["live"] + rec["receipts"]["archive"]) == rec["receipts"]["source"]
    first_src = dict(l.execute("select symbol, min(received_at) from s.bar_receipts group by symbol"))
    first_union = dict(l.execute("""select symbol, min(received_at) from (
            select symbol, received_at from main.bar_receipts union all select symbol, received_at from a.bar_receipts)
            group by symbol"""))
    rec["first_receipt_symbols"] = len(first_src)
    rec["first_receipt_mismatch"] = sum(1 for k, v in first_src.items() if first_union.get(k) != v)

    # 수집 커서(종목별 MAX(ts_utc))
    bad_cur = l.execute("""select count(*) from (select symbol, max(ts_utc) m from s.candles_1m group by symbol) x
        where x.m <> (select max(ts_utc) from main.candles_1m y where y.symbol=x.symbol)""").fetchone()[0]
    rec["collector_cursor"] = {"symbols": len(src_c), "mismatch": bad_cur,
                              "fetch_log_live": l.execute("select count(*) from fetch_log").fetchone()[0],
                              "fetch_log_source": l.execute("select count(*) from s.fetch_log").fetchone()[0]}

    # 스키마 동일성
    sch = lambda con, pref: [(r[0], r[1], r[2]) for r in con.execute(
        f"select type,name,sql from {pref}.sqlite_master where name not like 'sqlite_stat%' order by type,name")]
    rec["schema_identical_to_backup"] = sch(l, "main") == sch(l, "s")
    rec["schema"] = [{"type": t, "name": nm} for t, nm, _ in sch(l, "main")]
    OUT["reconciliation"] = rec
    dump_state()
    log(f"   keys {rec['keys_match']} content {rec['content_match']} receipts {rec['receipts']['sum_equals_source']} cursor_mismatch {bad_cur}")
    if os.environ.get("P84_PREP_ONLY") == "1":
        OUT["finished_at"] = datetime.now(KST).isoformat()
        OUT["elapsed_s"] = round((datetime.now(KST) - t_start).total_seconds(), 1)
        dump_state()
        log("PREP_ONLY: 절체 생략")
        return

    # ---------- 5) 절체 ----------
    log("5) 절체(원자 교체)")
    st2 = os.stat(LIVE)
    guard = {
        "live_sha_before": pre["live_sha256"],
        "live_sha_now": sha256_file(LIVE),
        "live_bytes_now": st2.st_size,
        "mtime_now": datetime.fromtimestamp(st2.st_mtime, KST).isoformat(),
        "in_extended_session": in_extended_session(datetime.now(ET)),
        "journal_files_present": [f for f in os.listdir(ACT) if f.startswith("us_1m.db-")],
    }
    guard["unchanged_since_backup"] = (guard["live_sha_now"] == guard["live_sha_before"]
                                       and guard["live_bytes_now"] == pre["bytes"])
    OUT["cutover_guard"] = guard
    if not guard["unchanged_since_backup"]:
        OUT["cutover"] = {"performed": False, "reason": "live changed since backup; abort before swap"}
        log("   중단: 백업 이후 라이브가 변했다")
    elif guard["in_extended_session"]:
        OUT["cutover"] = {"performed": False, "reason": "in extended session; refuse to swap"}
        log("   중단: 장중")
    else:
        precut = f"{ARCHDIR}/us_1m_precutover_{TS}.db"
        shutil.copystat(LIVE, NEW_LIVE)
        t0 = time.time()
        os.replace(LIVE, precut)          # 원본 보존(이름만 이동)
        os.replace(NEW_LIVE, LIVE)        # 새 라이브 원자 배치
        swap_s = round(time.time() - t0, 4)
        stn = os.stat(LIVE)
        cchk = ro(LIVE)
        post = {
            "performed": True, "precut_preserved": precut,
            "precut_bytes": os.path.getsize(precut),
            "new_bytes": stn.st_size, "new_mib": round(stn.st_size / 1048576, 2),
            "swap_seconds": swap_s,
            "new_sha256": sha256_file(LIVE),
            "rows": cchk.execute("select count(*) from candles_1m").fetchone()[0],
            "symbols": cchk.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
            "max_ts_kst": cchk.execute("select max(ts_kst) from candles_1m").fetchone()[0],
            "receipts": cchk.execute("select count(*) from bar_receipts").fetchone()[0],
            "quick_check": cchk.execute("pragma quick_check").fetchone()[0],
            "journal_mode": cchk.execute("pragma journal_mode").fetchone()[0],
            "aux_after": [f for f in os.listdir(ACT) if f.startswith("us_1m.db")],
            "pct_of_limit": round(stn.st_size / guard_fsize * 100, 2) if (guard_fsize := resource.getrlimit(resource.RLIMIT_FSIZE)[0]) > 0 else None,
        }
        cchk.close()
        post["rows_equal_split_live"] = post["rows"] == live_n
        OUT["cutover"] = post
        dump_state()
        log(f"   교체 완료 {post['new_mib']}MiB rows={post['rows']} quick={post['quick_check']}")

        # 아카이브 파트를 운영 아카이브 폴더로 이동
        if post["performed"]:
            hist_dest = f"{ARCHDIR}/us_1m_hist_pre{cut_dates[0].replace('-', '')}_{TS}.db"
            shutil.move(NEW_ARCH, hist_dest)
            OUT["archive_part"] = {"path": hist_dest, "bytes": os.path.getsize(hist_dest),
                                   "mib": round(os.path.getsize(hist_dest) / 1048576, 2), "rows": arch_n,
                                   "sha256": sha256_file(hist_dest)}
            manifest = {"kind": "us_history_manifest", "created_at": datetime.now(KST).isoformat(),
                        "live": LIVE, "history_files": [hist_dest],
                        "note": "라이브(최근 3세션+종목별 최신 봉) ∪ history_files = 절체 시점 전량. 겹침 0.",
                        "live_rows": post["rows"], "history_rows": arch_n,
                        "full_backup": new_bak}
            mpath = f"{ARCHDIR}/us_history_manifest.json"
            with open(mpath + ".tmp", "w") as f:
                json.dump(manifest, f, ensure_ascii=False, indent=1)
            os.replace(mpath + ".tmp", mpath)
            OUT["history_manifest"] = {"path": mpath, "content": manifest}

    l.close()

    OUT["finished_at"] = datetime.now(KST).isoformat()
    OUT["elapsed_s"] = round((datetime.now(KST) - t_start).total_seconds(), 1)
    dump_state()
    p = f"{WORK}/cutover_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(OUT, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: v for k, v in OUT.items() if k in ("preflight", "fresh_backup", "split", "cutover", "archive_part")},
                     ensure_ascii=False, indent=1)[:6000])
    print("WROTE", p)


if __name__ == "__main__":
    main()
