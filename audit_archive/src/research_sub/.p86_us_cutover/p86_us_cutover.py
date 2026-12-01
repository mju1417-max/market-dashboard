#!/usr/bin/env python3
"""US 1분봉 DB 2차 안전 분할 절체 (2026-11-25 10:20 KST, 미국 장외).

승인 #17068 / 예약 `scheduled-actions/🇺🇸-미국-db-안전분할-절체`.

단계
  preflight      라이브 상태·idle·지문 확인
  backup         state/archive/us_1m_precutover_20261125T1020.db 일관 백업 + 검증
  build          최근 3 ET 세션(+종목별 최신 봉) → live_new, 나머지 → hist_new
  verify         키·내용지문·종목별 커서·bar_receipts·스키마·quick_check·쓰기시험 전항목
  integrated_pre us_history 통합 조회 지표(절체 전)
  swap           가드 → os.replace → 아카이브 파트 배치 → 매니페스트 갱신
  post           교체 후 실측 + 통합 조회 대조 + BACKFILL_RANGE 복구 + eval JSON
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ET = timezone(timedelta(hours=-5))
ROOT = "<WORKSPACE>"
ACT = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
LIVE = f"{ACT}/us_1m.db"
ARCHDIR = f"{ACT}/archive"
BAK = f"{ARCHDIR}/us_1m_precutover_20261125T1020.db"
MANIFEST = f"{ARCHDIR}/us_history_manifest.json"
CHECK_SH = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh"
W = f"{ROOT}/research/.p86_us_cutover/cut"
STATE = f"{W}/state.json"
NEW_LIVE = f"{W}/live_new.db"
NEW_ARCH = f"{W}/hist_new.db"
KEEP_SESSIONS = 3
os.environ.setdefault("SQLITE_TMPDIR", f"{ROOT}/.sqltmp")
os.makedirs(W, exist_ok=True)
os.makedirs(f"{ROOT}/.sqltmp", exist_ok=True)


def log(m):
    print(f"[{datetime.now(KST).strftime('%H:%M:%S')}] {m}", flush=True)


def ro(p, timeout=120):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=timeout)
    c.execute("pragma busy_timeout=120000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-200000")
    return c


def sha_file(p, bs=1 << 22):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(bs), b""):
            h.update(b)
    return h.hexdigest()


def csha_candles(cur):
    h, n = hashlib.sha256(), 0
    for sym, ts, o, hi, lo, cl, v in cur:
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{v:.4f}\n".encode())
        n += 1
    return h.hexdigest(), n


def csha_receipts(cur):
    h, n = hashlib.sha256(), 0
    for sym, ts, rc in cur:
        h.update(f"{sym}|{ts}|{rc}\n".encode())
        n += 1
    return h.hexdigest(), n


def load():
    return json.load(open(STATE))


def save(s):
    tmp = STATE + ".tmp"
    json.dump(s, open(tmp, "w"), ensure_ascii=False, indent=1)
    os.replace(tmp, STATE)


def ddl_of(c):
    return [r[0] for r in c.execute(
        "select sql from sqlite_master where sql is not null and name not like 'sqlite_stat%' "
        "order by case type when 'table' then 0 else 1 end, rowid")]


def journal_aux(p):
    return [p + e for e in ("-journal", "-wal", "-shm") if os.path.exists(p + e)]


# ---------------------------------------------------------------- preflight
def phase_preflight(s):
    st = os.stat(LIVE)
    c = ro(LIVE)
    d = {
        "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
        "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds"),
        "journal_mode": c.execute("pragma journal_mode").fetchone()[0],
        "aux_files": journal_aux(LIVE),
        "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
        "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
        "partial_minutes": c.execute("select count(*) from partial_minutes").fetchone()[0],
        "min_ts_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
        "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        "now_et": datetime.now(ET).isoformat(timespec="seconds"),
        "in_extended_session": (datetime.now(ET).weekday() < 5
                                and 4 <= datetime.now(ET).hour < 20),
    }
    c.close()
    d["sha256"] = sha_file(LIVE)
    s["preflight"] = d
    save(s)
    log(f"preflight {d['mib']}MiB rows={d['rows']} syms={d['symbols']} receipts={d['receipts']} "
        f"aux={d['aux_files']} in_session={d['in_extended_session']}")
    return d


# ------------------------------------------------------------------- backup
def phase_backup(s):
    for ext in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(BAK + ext):
            os.remove(BAK + ext)
    src = ro(LIVE)
    t0 = time.time()
    d = sqlite3.connect(BAK)
    src.backup(d, pages=8192)
    d.execute("pragma journal_mode=delete")
    d.close()
    src.close()
    sec = round(time.time() - t0, 2)
    c = ro(BAK)
    b = {
        "path": BAK, "seconds": sec, "bytes": os.path.getsize(BAK),
        "mib": round(os.path.getsize(BAK) / 1048576, 2),
        "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
        "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
        "partial_minutes": c.execute("select count(*) from partial_minutes").fetchone()[0],
        "quick_check": c.execute("pragma quick_check").fetchone()[0],
        "integrity_check": c.execute("pragma integrity_check").fetchone()[0],
        "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
        "sha256": None,
    }
    t0 = time.time()
    b["content_sha256"], b["content_rows"] = csha_candles(
        c.execute("select symbol, ts_utc, open, high, low, close, volume from candles_1m "
                  "order by symbol, ts_utc"))
    b["content_sha_seconds"] = round(time.time() - t0, 1)
    t0 = time.time()
    b["receipts_sha256"], b["receipt_rows"] = csha_receipts(
        c.execute("select symbol, bar_ts, received_at from bar_receipts order by symbol, bar_ts"))
    b["receipts_sha_seconds"] = round(time.time() - t0, 1)
    c.close()
    b["sha256"] = sha_file(BAK)
    b["rows_equal_preflight"] = b["rows"] == s["preflight"]["rows"]
    b["receipts_equal_preflight"] = b["receipts"] == s["preflight"]["receipts"]
    s["backup"] = b
    save(s)
    log(f"backup {b['mib']}MiB {sec}s rows={b['rows']} receipts={b['receipts']} "
        f"quick={b['quick_check']} content={b['content_sha256'][:12]} receipts_sha={b['receipts_sha256'][:12]}")
    return b


# -------------------------------------------------------------------- build
def phase_build(s):
    b = ro(s["backup"]["path"])
    sessions = dict(b.execute(
        "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d"))
    dates = sorted(sessions)
    keep = dates[-KEEP_SESSIONS:]
    cut_utc = int(datetime.strptime(keep[0], "%Y-%m-%d").replace(tzinfo=ET).timestamp())
    s["plan"] = {"keep_sessions": KEEP_SESSIONS, "kept_et_dates": keep,
                 "cutoff_et": keep[0], "cutoff_utc": cut_utc,
                 "cutoff_utc_iso": datetime.fromtimestamp(cut_utc, timezone.utc).isoformat(),
                 "sessions_in_backup": sessions,
                 "dropped_et_dates": [d for d in dates if d not in keep]}
    ddl = ddl_of(b)
    save(s)
    log(f"plan keep={keep} cut={keep[0]} ({s['plan']['cutoff_utc_iso']}) "
        f"drop={s['plan']['dropped_et_dates']}")

    def mk(p):
        for ext in ("", "-journal", "-wal", "-shm"):
            if os.path.exists(p + ext):
                os.remove(p + ext)
        c = sqlite3.connect(p)
        c.execute("pragma journal_mode=delete")
        c.execute("pragma synchronous=OFF")
        c.execute("pragma temp_store=memory")
        c.execute("pragma cache_size=-200000")
        for d in ddl:
            c.execute(d)
        c.execute("ATTACH DATABASE ? AS s", (f"file:{s['backup']['path']}?mode=ro",))
        c.execute("CREATE TEMP TABLE lastkey AS "
                  "SELECT symbol, MAX(ts_utc) ts FROM s.candles_1m GROUP BY symbol")
        c.execute("CREATE UNIQUE INDEX temp.lastkey_pk ON lastkey(symbol, ts)")
        return c

    # 1) 새 라이브: 최근 3 세션 + 종목별 최신 봉
    t0 = time.time()
    c = mk(NEW_LIVE)
    c.execute("""INSERT INTO main.candles_1m
        SELECT c2.symbol, c2.ts_utc, c2.ts_kst, c2.open, c2.high, c2.low, c2.close, c2.volume
          FROM s.candles_1m c2 LEFT JOIN temp.lastkey k ON k.symbol=c2.symbol AND k.ts=c2.ts_utc
         WHERE c2.ts_utc >= ? OR k.symbol IS NOT NULL""", (cut_utc,))
    log(f"   live candles {round(time.time()-t0,1)}s")
    # 2) 아카이브 파트: 컷오프 이전이면서 종목별 최신 봉이 아닌 것
    t0 = time.time()
    a = mk(NEW_ARCH)
    a.execute("""INSERT INTO main.candles_1m
        SELECT c2.symbol, c2.ts_utc, c2.ts_kst, c2.open, c2.high, c2.low, c2.close, c2.volume
          FROM s.candles_1m c2 LEFT JOIN temp.lastkey k ON k.symbol=c2.symbol AND k.ts=c2.ts_utc
         WHERE c2.ts_utc < ? AND k.symbol IS NULL""", (cut_utc,))
    log(f"   archive candles {round(time.time()-t0,1)}s")
    for x in (c, a):
        x.execute("DROP TABLE IF EXISTS temp.lastkey")
    a.commit()
    a.execute("DROP TABLE IF EXISTS temp.lastkey") if False else None
    # 3) bar_receipts: 아카이브 봉에 속한 영수증 → 아카이브, 나머지 전부 → 라이브(고아 영수증 보존)
    a.execute("""INSERT INTO main.bar_receipts SELECT r.* FROM s.bar_receipts r
        WHERE EXISTS (SELECT 1 FROM main.candles_1m x WHERE x.symbol=r.symbol AND x.ts_utc=r.bar_ts)""")
    a.commit()
    c.execute("ATTACH DATABASE ? AS ar", (f"file:{NEW_ARCH}?mode=ro",))
    c.execute("""INSERT INTO main.bar_receipts SELECT r.* FROM s.bar_receipts r
        WHERE NOT EXISTS (SELECT 1 FROM ar.bar_receipts z WHERE z.symbol=r.symbol AND z.bar_ts=r.bar_ts)""")
    c.execute("INSERT INTO partial_minutes SELECT * FROM s.partial_minutes")
    c.execute("INSERT INTO fetch_log SELECT * FROM s.fetch_log")
    c.execute("UPDATE fetch_log SET candles_saved=(SELECT count(*) FROM candles_1m x "
              "WHERE x.symbol=fetch_log.symbol)")
    c.commit()
    # 아카이브 파트 fetch_log 도 자기 내용 기준으로 다시 계산
    a.execute("UPDATE fetch_log SET candles_saved=(SELECT count(*) FROM candles_1m x "
              "WHERE x.symbol=fetch_log.symbol)")
    a.commit()

    def stat(x, p):
        return {"path": p, "bytes": os.path.getsize(p), "mib": round(os.path.getsize(p) / 1048576, 2),
                "rows": x.execute("select count(*) from candles_1m").fetchone()[0],
                "symbols": x.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
                "receipts": x.execute("select count(*) from bar_receipts").fetchone()[0],
                "fetch_log": x.execute("select count(*) from fetch_log").fetchone()[0],
                "partial_minutes": x.execute("select count(*) from partial_minutes").fetchone()[0],
                "min_ts_kst": x.execute("select min(ts_kst) from candles_1m").fetchone()[0],
                "max_ts_kst": x.execute("select max(ts_kst) from candles_1m").fetchone()[0],
                "max_ts_utc": x.execute("select max(ts_utc) from candles_1m").fetchone()[0],
                "quick_check": x.execute("pragma quick_check").fetchone()[0]}

    s["split"] = {"live": stat(c, NEW_LIVE), "archive": stat(a, NEW_ARCH)}
    s["split"]["rows_sum_equals_backup"] = (
        s["split"]["live"]["rows"] + s["split"]["archive"]["rows"] == s["backup"]["rows"])
    s["split"]["receipts_sum_equals_backup"] = (
        s["split"]["live"]["receipts"] + s["split"]["archive"]["receipts"] == s["backup"]["receipts"])
    c.close()
    a.close()
    b.close()
    save(s)
    log(f"build live {s['split']['live']['mib']}MiB rows={s['split']['live']['rows']} "
        f"({s['split']['live']['min_ts_kst']}~{s['split']['live']['max_ts_kst']}); "
        f"hist {s['split']['archive']['mib']}MiB rows={s['split']['archive']['rows']}; "
        f"sum_ok={s['split']['rows_sum_equals_backup']} rec_ok={s['split']['receipts_sum_equals_backup']}")
    return s["split"]


# ------------------------------------------------------------------- verify
def phase_verify(s):
    bak = s["backup"]["path"]
    l = ro(NEW_LIVE)
    l.execute("ATTACH DATABASE ? AS a", (f"file:{NEW_ARCH}?mode=ro",))
    l.execute("ATTACH DATABASE ? AS s", (f"file:{bak}?mode=ro",))
    one = lambda q, *p: l.execute(q, p).fetchone()[0]
    v = {}
    v["keys_source"] = one("select count(*) from s.candles_1m")
    v["keys_live"] = one("select count(*) from main.candles_1m")
    v["keys_hist"] = one("select count(*) from a.candles_1m")
    v["keys_union"] = one("select count(*) from (select symbol,ts_utc from main.candles_1m "
                          "union select symbol,ts_utc from a.candles_1m)")
    v["overlap_live_hist"] = one("select count(*) from (select symbol,ts_utc from main.candles_1m "
                                 "intersect select symbol,ts_utc from a.candles_1m)")
    v["missing_from_split"] = one("""select count(*) from s.candles_1m x where
        not exists(select 1 from main.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)
        and not exists(select 1 from a.candles_1m z where z.symbol=x.symbol and z.ts_utc=x.ts_utc)""")
    v["extra_in_live"] = one("""select count(*) from main.candles_1m x where not exists
        (select 1 from s.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)""")
    v["extra_in_hist"] = one("""select count(*) from a.candles_1m x where not exists
        (select 1 from s.candles_1m y where y.symbol=x.symbol and y.ts_utc=x.ts_utc)""")
    v["split_keys"] = v["keys_live"] + v["keys_hist"]
    v["keys_pass"] = (v["keys_source"] == v["keys_union"] == v["split_keys"]
                      and v["overlap_live_hist"] == 0 and v["missing_from_split"] == 0
                      and v["extra_in_live"] == 0 and v["extra_in_hist"] == 0)
    log(f"   keys {v['keys_pass']} ({v['split_keys']}/{v['keys_source']}, overlap {v['overlap_live_hist']})")

    t0 = time.time()
    v["content_sha256"], v["content_rows"] = csha_candles(l.execute(
        "select symbol, ts_utc, open, high, low, close, volume from "
        "(select * from main.candles_1m union all select * from a.candles_1m) order by symbol, ts_utc"))
    v["content_sha_source"] = s["backup"]["content_sha256"]
    v["content_match"] = v["content_sha256"] == v["content_sha_source"]
    v["content_seconds"] = round(time.time() - t0, 1)
    log(f"   content {v['content_match']} ({v['content_rows']}행 {v['content_seconds']}s)")

    src_c = dict(l.execute("select symbol,count(*) from s.candles_1m group by symbol"))
    lc = dict(l.execute("select symbol,count(*) from main.candles_1m group by symbol"))
    ac = dict(l.execute("select symbol,count(*) from a.candles_1m group by symbol"))
    bad = [{"symbol": k, "source": n, "live": lc.get(k, 0), "archive": ac.get(k, 0)}
           for k, n in src_c.items() if lc.get(k, 0) + ac.get(k, 0) != n]
    v["per_symbol"] = {"symbols": len(src_c), "mismatch": len(bad), "examples": bad[:5]}
    v["symbols_with_cursor_in_live"] = one(
        "select count(*) from (select distinct symbol from s.candles_1m) d "
        "where exists(select 1 from main.candles_1m x where x.symbol=d.symbol)")
    v["cursor_mismatch"] = one("""select count(*) from (select symbol, max(ts_utc) m from s.candles_1m
        group by symbol) x where x.m <> (select max(ts_utc) from main.candles_1m y where y.symbol=x.symbol)""")
    v["cursor_pass"] = (v["per_symbol"]["mismatch"] == 0
                        and v["symbols_with_cursor_in_live"] == len(src_c)
                        and v["cursor_mismatch"] == 0)
    log(f"   cursor {v['cursor_pass']} symbols={v['symbols_with_cursor_in_live']}/{len(src_c)} "
        f"mismatch={v['cursor_mismatch']} per_symbol_mismatch={v['per_symbol']['mismatch']}")

    t0 = time.time()
    v["receipts_sha256"], v["receipts_rows"] = csha_receipts(l.execute(
        "select symbol, bar_ts, received_at from (select * from main.bar_receipts "
        "union all select * from a.bar_receipts) order by symbol, bar_ts"))
    v["receipts_sha_source"] = s["backup"]["receipts_sha256"]
    v["receipts"] = {
        "source": one("select count(*) from s.bar_receipts"),
        "live": one("select count(*) from main.bar_receipts"),
        "hist": one("select count(*) from a.bar_receipts"),
        "overlap": one("select count(*) from (select symbol,bar_ts from main.bar_receipts "
                       "intersect select symbol,bar_ts from a.bar_receipts)"),
        "orphan_receipts_kept": one("""select count(*) from s.bar_receipts r where not exists
            (select 1 from s.candles_1m x where x.symbol=r.symbol and x.ts_utc=r.bar_ts)"""),
    }
    v["receipts"]["sum_equals_source"] = (v["receipts"]["live"] + v["receipts"]["hist"]
                                          == v["receipts"]["source"])
    v["receipts_match"] = (v["receipts_sha256"] == v["receipts_sha_source"]
                           and v["receipts"]["sum_equals_source"]
                           and v["receipts"]["overlap"] == 0)
    v["receipts_seconds"] = round(time.time() - t0, 1)
    # 종목별 최초 수신시각(bar_receipts 최초) 일치
    first_src = dict(l.execute("select symbol, min(received_at) from s.bar_receipts group by symbol"))
    first_union = dict(l.execute("""select symbol, min(received_at) from (
            select symbol, received_at from main.bar_receipts union all
            select symbol, received_at from a.bar_receipts) group by symbol"""))
    v["first_receipt"] = {"symbols": len(first_src),
                          "mismatch": sum(1 for k, x in first_src.items() if first_union.get(k) != x)}
    log(f"   receipts {v['receipts_match']} ({v['receipts']['live']}+{v['receipts']['hist']}"
        f"={v['receipts']['source']}, overlap {v['receipts']['overlap']}, "
        f"orphan {v['receipts']['orphan_receipts_kept']}, first_mismatch {v['first_receipt']['mismatch']})")

    sch = lambda pref: [tuple(r) for r in l.execute(
        f"select type,name,sql from {pref}.sqlite_master where name not like 'sqlite_stat%' order by type,name")]
    v["schema_identical_to_backup"] = sch("main") == sch("s")
    v["schema_identical_hist"] = sch("a") == sch("s")
    v["quick_check_live"] = one("pragma main.quick_check")
    v["quick_check_hist"] = one("pragma a.quick_check")
    v["fetch_log_live"] = one("select count(*) from main.fetch_log")
    v["fetch_log_source"] = one("select count(*) from s.fetch_log")
    l.close()

    # 쓰기 시험: 새 라이브 **사본**에서만
    wt = f"{W}/write_test.db"
    for ext in ("", "-journal", "-wal", "-shm"):
        if os.path.exists(wt + ext):
            os.remove(wt + ext)
    t0 = time.time()
    shutil.copyfile(NEW_LIVE, wt)
    c = sqlite3.connect(wt, timeout=30)
    c.execute("pragma journal_mode=delete")
    base = c.execute("select count(*) from candles_1m").fetchone()[0]
    base_rec = c.execute("select count(*) from bar_receipts").fetchone()[0]
    new_ts = c.execute("select max(ts_utc) from candles_1m").fetchone()[0] + 60
    c.execute("INSERT OR IGNORE INTO candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume) "
              "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
              ("TEST86", new_ts, datetime.fromtimestamp(new_ts, KST).strftime("%Y-%m-%dT%H:%M:%S"),
               1.0, 1.1, 0.9, 1.05, 1000))
    c.execute("INSERT OR IGNORE INTO bar_receipts (symbol, bar_ts, received_at) VALUES (?,?,?)",
              ("TEST86", new_ts, int(time.time())))
    c.execute("INSERT OR IGNORE INTO candles_1m VALUES (?,?,?,?,?,?,?,?)",
              ("TEST86", new_ts, "dup", 2.0, 2.0, 2.0, 2.0, 2.0))
    c.commit()
    after = c.execute("select count(*) from candles_1m").fetchone()[0]
    rec_after = c.execute("select count(*) from bar_receipts").fetchone()[0]
    dup = c.execute("select count(*) from candles_1m where symbol='TEST86'").fetchone()[0]
    kept_first = c.execute("select close from candles_1m where symbol='TEST86'").fetchone()[0] == 1.05
    c.execute("delete from candles_1m where symbol='TEST86'")
    c.execute("delete from bar_receipts where symbol='TEST86'")
    c.commit()
    restored = c.execute("select count(*) from candles_1m").fetchone()[0]
    restored_rec = c.execute("select count(*) from bar_receipts").fetchone()[0]
    qk = c.execute("pragma quick_check").fetchone()[0]
    c.close()
    v["write_test"] = {"path": wt, "rows_before": base, "rows_after_insert": after,
                       "receipts_before": base_rec, "receipts_after": rec_after,
                       "dup_key_ignored": dup == 1, "kept_first_value": kept_first,
                       "rows_after_cleanup": restored, "receipts_after_cleanup": restored_rec,
                       "cleanup_restores": restored == base and restored_rec == base_rec,
                       "quick_check": qk, "seconds": round(time.time() - t0, 1)}
    v["write_pass"] = (after == base + 1 and rec_after == base_rec + 1 and dup == 1 and kept_first
                       and v["write_test"]["cleanup_restores"] and qk == "ok")
    log(f"   write_test {v['write_pass']} {v['write_test']}")

    v["ALL_PASS"] = bool(v["keys_pass"] and v["content_match"] and v["cursor_pass"]
                         and v["receipts_match"] and v["first_receipt"]["mismatch"] == 0
                         and v["schema_identical_to_backup"] and v["schema_identical_hist"]
                         and v["quick_check_live"] == "ok" and v["quick_check_hist"] == "ok"
                         and v["write_pass"] and v["fetch_log_live"] == v["fetch_log_source"])
    s["verify"] = v
    save(s)
    log(f"verify ALL_PASS={v['ALL_PASS']}")
    return v["ALL_PASS"]


# ----------------------------------------------------------- integrated_pre
def integrated_metrics(tag):
    sys.path.insert(0, f"{ROOT}/research")
    import us_history
    import importlib
    importlib.reload(us_history)
    t0 = time.time()
    con = us_history.connect_us()
    rows = con.execute("select count(*) from candles_1m_all").fetchone()[0]
    t1 = time.time()
    sha, n = csha_candles(con.execute(
        "select symbol, ts_utc, open, high, low, close, volume from candles_1m_all "
        "order by symbol, ts_utc"))
    t2 = time.time()
    m = {
        "tag": tag, "rows": rows, "hashed_rows": n, "content_sha256": sha,
        "symbols": con.execute("select count(distinct symbol) from candles_1m_all").fetchone()[0],
        "symbols_240plus": con.execute(
            "select count(*) from (select symbol from candles_1m_all group by symbol "
            "having count(*) >= 240)").fetchone()[0],
        "receipts": con.execute("select count(*) from bar_receipts_all").fetchone()[0],
        "live_rows": con.execute("select count(*) from candles_1m").fetchone()[0],
        "history_files": [str(p) for p in us_history.history_files()],
        "count_seconds": round(t1 - t0, 1), "sha_seconds": round(t2 - t1, 1),
    }
    con.close()
    log(f"integrated[{tag}] rows={m['rows']} symbols={m['symbols']} 240+={m['symbols_240plus']} "
        f"receipts={m['receipts']} sha={sha[:12]}")
    return m


def phase_integrated_pre(s):
    s["integrated_pre"] = integrated_metrics("pre")
    save(s)


# --------------------------------------------------------------------- swap
def phase_swap(s):
    st = os.stat(LIVE)
    g = {"live_sha_now": sha_file(LIVE), "live_sha_before": s["preflight"]["sha256"],
         "bytes_now": st.st_size, "bytes_before": s["preflight"]["bytes"],
         "mtime_now_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds"),
         "aux_files": journal_aux(LIVE),
         "in_extended_session": (datetime.now(ET).weekday() < 5
                                 and 4 <= datetime.now(ET).hour < 20)}
    g["pass"] = (g["live_sha_now"] == g["live_sha_before"] and g["bytes_now"] == g["bytes_before"]
                 and not g["aux_files"] and not g["in_extended_session"])
    s["swap_guard"] = g
    save(s)
    log(f"swap guard pass={g['pass']} sha_eq={g['live_sha_now']==g['live_sha_before']} aux={g['aux_files']}")
    if not g["pass"]:
        s["swap"] = {"performed": False, "reason": "guard failed"}
        save(s)
        return False

    ts = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    hdest = f"{ARCHDIR}/us_1m_hist_pre{s['plan']['cutoff_et'].replace('-', '')}_{ts}.db"
    os.chmod(NEW_LIVE, 0o644)
    shutil.copystat(LIVE, NEW_LIVE)
    t0 = time.time()
    os.replace(NEW_LIVE, LIVE)          # 원자 교체(원본은 검증된 백업 BAK 에 보존)
    swap_s = round(time.time() - t0, 4)
    os.replace(NEW_ARCH, hdest)
    log(f"swap done {swap_s}s, hist part {hdest}")

    # 매니페스트 갱신 (기존 부품 유지 + 새 부품 추가)
    man = json.load(open(MANIFEST))
    files = [p for p in man.get("history_files", []) if os.path.exists(p)]
    files.append(hdest)
    hist_rows = 0
    for p in files:
        x = ro(p)
        hist_rows += x.execute("select count(*) from candles_1m").fetchone()[0]
        x.close()
    c = ro(LIVE)
    live_rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    c.close()
    new_man = dict(man)
    new_man.update({
        "history_files": files,
        "live_rows": live_rows,
        "history_rows": hist_rows,
        "history_rows_total": hist_rows,
        "union_rows_total": live_rows + hist_rows,
        "precutover_copy": BAK,
        "updated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "cutovers": (man.get("cutovers") or []) + [{
            "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
            "kept_et_dates": s["plan"]["kept_et_dates"], "cutoff_et": s["plan"]["cutoff_et"],
            "live_rows": live_rows, "new_history_part": hdest,
            "new_history_rows": s["split"]["archive"]["rows"],
        }],
        "note": ("라이브(최근 3 ET 세션 + 종목별 최신 봉) ∪ history_files = 절체 시점 전량(겹침 0). "
                 "연구 코드는 research/us_history.py connect_us() 로 통합 조회한다."),
    })
    with open(MANIFEST + ".tmp", "w") as f:
        json.dump(new_man, f, ensure_ascii=False, indent=1)
    os.replace(MANIFEST + ".tmp", MANIFEST)

    s["swap"] = {"performed": True, "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
                 "swap_seconds": swap_s, "hist_path": hdest,
                 "hist_bytes": os.path.getsize(hdest),
                 "hist_mib": round(os.path.getsize(hdest) / 1048576, 2),
                 "hist_sha256": sha_file(hdest),
                 "manifest": MANIFEST, "manifest_content": new_man}
    save(s)
    return True


# --------------------------------------------------------------------- post
def phase_post(s):
    st = os.stat(LIVE)
    c = ro(LIVE)
    p = {"bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
         "pct_of_512mib": round(st.st_size / 536870912 * 100, 2),
         "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
         "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
         "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
         "fetch_log": c.execute("select count(*) from fetch_log").fetchone()[0],
         "min_ts_kst": c.execute("select min(ts_kst) from candles_1m").fetchone()[0],
         "max_ts_kst": c.execute("select max(ts_kst) from candles_1m").fetchone()[0],
         "quick_check": c.execute("pragma quick_check").fetchone()[0],
         "journal_mode": c.execute("pragma journal_mode").fetchone()[0],
         "aux_files": journal_aux(LIVE),
         "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds"),
         "sha256": sha_file(LIVE)}
    c.close()
    p["remaining_mib_to_512mib"] = round((536870912 - st.st_size) / 1048576, 2)
    p["rows_equal_split"] = p["rows"] == s["split"]["live"]["rows"]
    s["post"] = p
    save(s)
    log(f"post {p['mib']}MiB ({p['pct_of_512mib']}%) rows={p['rows']} quick={p['quick_check']} "
        f"여유={p['remaining_mib_to_512mib']}MiB")

    s["integrated_post"] = integrated_metrics("post")
    pre, post = s["integrated_pre"], s["integrated_post"]
    cmp = {"rows_equal": pre["rows"] == post["rows"],
           "content_sha_equal": pre["content_sha256"] == post["content_sha256"],
           "symbols_equal": pre["symbols"] == post["symbols"],
           "symbols_240plus_equal": pre["symbols_240plus"] == post["symbols_240plus"],
           "receipts_equal": pre["receipts"] == post["receipts"]}
    cmp["PASS"] = all(cmp.values())
    s["integrated_compare"] = cmp
    save(s)
    log(f"integrated compare {cmp}")

    # BACKFILL_RANGE 1d → 5d 복구 (이미 5d 면 기존 기록 유지)
    txt = open(CHECK_SH, encoding="utf-8").read()
    if 'BACKFILL_RANGE = "5d"' in txt and s.get("backfill_range", {}).get("applied"):
        s["backfill_range"] = dict(s["backfill_range"], verified_again=True)
    elif 'BACKFILL_RANGE = "1d"' in txt:
        txt2 = txt.replace('BACKFILL_RANGE = "1d"', 'BACKFILL_RANGE = "5d"', 1)
        tmp = CHECK_SH + ".tmp"
        open(tmp, "w", encoding="utf-8").write(txt2)
        shutil.copymode(CHECK_SH, tmp)
        os.replace(tmp, CHECK_SH)
        s["backfill_range"] = {"before": "1d", "after": "5d", "applied": True}
    else:
        s["backfill_range"] = {"applied": False,
                               "grep": [ln for ln in txt.splitlines() if "BACKFILL_RANGE =" in ln]}
    save(s)
    log(f"BACKFILL_RANGE {s['backfill_range']}")
    return p


def phase_report(s):
    out = {
        "kind": "us_cutover_20261125",
        "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "approval": "#17068",
        "scope": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db 만",
        "before": s["preflight"], "backup": s["backup"], "split_plan": s["plan"],
        "split": s["split"], "verify": s["verify"], "swap_guard": s.get("swap_guard"),
        "swap": {k: v for k, v in (s.get("swap") or {}).items() if k != "manifest_content"},
        "manifest_after": s.get("swap", {}).get("manifest_content"),
        "after": s["post"],
        "integrated": {"pre": s["integrated_pre"], "post": s["integrated_post"],
                       "compare": s["integrated_compare"]},
        "backfill_range": s.get("backfill_range_restore", s.get("backfill_range")),
    }
    p = f"{ROOT}/research/evaluation_summaries/us_cutover_20261125.json"
    os.makedirs(os.path.dirname(p), exist_ok=True)
    json.dump(out, open(p + ".tmp", "w"), ensure_ascii=False, indent=1)
    os.replace(p + ".tmp", p)
    log(f"report → {p}")
    return p


if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else "all"
    s = load() if os.path.exists(STATE) else {}
    t0 = time.time()
    if step in ("all", "preflight"):
        phase_preflight(s)
    if step in ("all", "backup"):
        phase_backup(s)
    if step in ("all", "build"):
        phase_build(s)
    if step in ("all", "verify"):
        if not phase_verify(s):
            log("VERIFY FAIL — 교체하지 않음")
            sys.exit(3)
    if step in ("all", "integrated_pre"):
        phase_integrated_pre(s)
    if step in ("all", "swap"):
        if not phase_swap(s):
            log("SWAP ABORT")
            sys.exit(4)
    if step in ("all", "post"):
        phase_post(s)
    if step in ("all", "report"):
        phase_report(s)
    log(f"done {step} in {round(time.time() - t0, 1)}s")
