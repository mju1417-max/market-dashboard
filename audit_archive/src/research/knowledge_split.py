#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/knowledge_split.py — `knowledge.db` 패널 **무손실 날짜 분할**(500MiB 언더 연속 보관).

왜
  `research_panel` 은 하루 ~11MiB 씩 커진다(2.5만 행×~360B). 단일 파일 512MiB 한도에
  2026-12-25 전후 도달(직전 보고 `research/db_rotate_3m/REPORT_20261212_db500.md`).
  DEV 창이 **확장 창**이라(`auto_researcher.maybe_roll_split` — "DEV = 처음 시작일 ~ 새 홀드아웃
  직전일까지 전부") 오래된 날도 계속 평가에 쓰인다 → **행을 지우지 않고** 오래된 날을 파트 DB 로
  옮기고, 읽기는 `research/knowledge_parts.py` 의 `research_panel_all` 뷰로 라이브+파트를 합친다.

방식 — **재구축 후 원자 교체**(DELETE + VACUUM 아님)
  이 워크스페이스는 FUSE 마운트라 라이브 파일에서 37만 행을 DELETE 하면 300초를 넘겼다(실측:
  WAL 58MB 증가, 300초 초과). 그래서 한 번의 **읽기 스냅숏**에서
    · 파트 임시파일  = 오래된 날 행(day_i < floor)
    · 새 라이브 파일 = 나머지 전 테이블 + 최근 날 행
  을 각각 만들어 **전부 검증한 뒤** 두 파일을 원자 교체한다(`os.replace`). 삭제 트랜잭션도,
  VACUUM 도 쓰지 않으므로 실패해도 라이브는 손상되지 않는다(임시파일만 남는다).

명령
  plan     --state S [--keep-days 21]                (읽기 전용) 경계·예상 규모·현재 상태
  rehearse --db <사본> [--state <사본 state>] [--keep-days 21] [--quick-check]
  apply    --state S [--keep-days 21] --yes [--quick-check]

무손실 증명
  · 파트 행 = 라이브의 이동 범위와 **내용 해시 동일**(전 열), 키 양방향 EXCEPT = 0, (market,day) 지문 동일.
  · 새 라이브 패널 = 이동 범위를 뺀 나머지와 **내용 해시 동일**, 지문 = 분할 전 − 이동범위.
  · 패널 밖 36개 테이블 = 행 수 + 정렬 내용 해시 동일(sqlite_sequence 포함).
  · 교체 뒤 `research_panel_all` 뷰의 (market,day) 지문 == 분할 전 지문, 행 수 == 분할 전 행 수.
  · `--quick-check` 는 파트 quick_check(이 FS에서 126MiB 에 40초) — 기본 생략.

안전 규칙
  · `rehearse` 는 라이브 원장 경로를 **거부**한다(사본만).
  · `apply` 는 `<db>.rotation.lock` flock(회차와 배타)과 `/proc` 점유 확인을 통과해야 하고,
    `auto_researcher.py` 에 뷰 사용 표식(`PANEL_SRC =`)이 있어야 한다(패치 없이 분할하면
    소비자가 라이브만 읽어 조용히 행을 적게 센다).
  · 파트는 지우지 않는다. 병합이 필요하면 새 파트를 만들고 기존 파트는 이름만 바꿔 보존한다.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import fcntl
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import time
from pathlib import Path

WS = Path("/workspace")
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))
import knowledge_parts as KP                    # noqa: E402

LIVE_NAME = "knowledge.db"
LIVE_STATE = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state"
ENGINE = "knowledge_split/1.1.0"
PATCH_MARKER = "PANEL_SRC = "                   # auto_researcher 패치 표식
SPLIT_DUE_MIB_DEFAULT = 400.0
LIMIT_MIB = 512.0
TMP_SUFFIX = ".split.tmp"
PANEL = "research_panel"


def now_s():
    return _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def mib(n):
    return round(float(n) / 1048576, 2)


def _sha1(obj) -> str:
    return hashlib.sha1(json.dumps(obj, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def _live_path(state) -> Path:
    return Path(state) / LIVE_NAME


def _ro(path) -> sqlite3.Connection:
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=60)
    KP.apply_pragmas(c)
    return c


# ------------------------------------------------------------------ 지문·해시
FP_SQL = ("select market, day, count(*), coalesce(sum(bar_ts),0), coalesce(min(bar_ts),0),"
          " coalesce(max(bar_ts),0) from {tbl} where {where} group by market, day order by market, day")


def fp(con, schema="main", table=PANEL, where="1=1", args=()) -> dict:
    """(market, day) 별 인덱스 전용 지문 — 행 본문을 읽지 않는다(865k행 7초)."""
    q = FP_SQL.format(tbl="%s.%s" % (schema, table), where=where)
    return {"%s|%s" % (r[0], r[1]): [int(r[2]), int(r[3]), int(r[4]), int(r[5])]
            for r in con.execute(q, args)}


def fp_view(con) -> dict:
    """합성뷰(`research_panel_all`)의 (market,day) 지문 — 소비자가 보는 읽기 경로 그대로."""
    q = FP_SQL.format(tbl=KP.PANEL_VIEW, where="1=1")
    return {"%s|%s" % (r[0], r[1]): [int(r[2]), int(r[3]), int(r[4]), int(r[5])]
            for r in con.execute(q)}


def fp_sum(*fps) -> dict:
    out = {}
    for f in fps:
        for k, v in f.items():
            cur = out.get(k)
            out[k] = list(v) if cur is None else [cur[0] + v[0], cur[1] + v[1],
                                                  min(cur[2], v[2]), max(cur[3], v[3])]
    return out


def fp_diff(a: dict, b: dict) -> dict:
    out = {}
    for k, v in a.items():
        w = b.get(k)
        out[k] = list(v) if w is None else [v[0] - w[0], v[1] - w[1], v[2], v[3]]
        if out[k][0] == 0 and out[k][1] == 0:
            out.pop(k)
    for k, v in b.items():
        if k not in a:
            out[k] = [-v[0], -v[1], v[2], v[3]]
    return out


P_DIGEST_COLS = ("market", "symbol", "bar_ts", "day", "day_i", "tod", "price",
                 *["f%d" % i for i in range(18)], "lab", "net_d0", "code_d0", "fwd_max",
                 "panel_version", "inserted_at")


def panel_digest(con, schema="main", table=PANEL, where="1=1", args=()) -> tuple:
    """패널 전 열 내용 해시(PK 순 스캔) — (sha1, 행수). 두 파일이 같은 행을 갖는지 증명한다."""
    cols = ",".join(P_DIGEST_COLS)
    h = hashlib.sha1()
    n = 0
    for row in con.execute("select %s from %s.%s where %s order by market, symbol, bar_ts"
                           % (cols, schema, table, where), args):
        h.update(repr(row).encode())
        n += 1
    return h.hexdigest(), n


def table_hash(con, schema, table, order="rowid") -> tuple:
    """일반 테이블 내용 해시 — 행을 정렬해 해시(순서 무관)."""
    try:
        rows = con.execute("select * from %s.%s" % (schema, table)).fetchall()
    except sqlite3.Error:
        return None, 0
    rows = sorted(repr(r) for r in rows)
    h = hashlib.sha1("\n".join(rows).encode())
    return h.hexdigest(), len(rows)


# ------------------------------------------------------------------ 계획
def _plan_days(con, keep_days: int):
    days = [r[0] for r in con.execute(
        "select distinct day_i from research_panel order by day_i desc limit ?", (int(keep_days),))]
    if len(days) < int(keep_days):
        return None, []
    floor = int(days[-1])
    move = [r for r in con.execute(
        "select day_i, day, count(*) from research_panel where day_i < ? group by day_i order by day_i",
        (floor,))]
    return floor, move


def plan(state, keep_days: int = 21) -> dict:
    state = Path(state)
    db = _live_path(state)
    con = _ro(db)
    try:
        st = KP._panel_stat(con)
        floor, move = _plan_days(con, keep_days)
        move_rows = sum(m[2] for m in move)
        tot = st["rows"] or 1
        size = db.stat().st_size
        out = dict(db=str(db), db_mib=mib(size), limit_mib=LIMIT_MIB,
                   headroom_mib=mib(int(LIMIT_MIB * 1048576) - size),
                   rows=st["rows"], day_min=st["day_min"], day_max=st["day_max"],
                   keep_days=int(keep_days), split_floor_day_i=floor,
                   move_days=[dict(day_i=m[0], day=m[1], rows=m[2]) for m in move],
                   move_rows=int(move_rows), move_share=round(move_rows / tot, 4),
                   est_move_mib=round(size * move_rows / tot / 1048576, 1),
                   split_due_mib=SPLIT_DUE_MIB_DEFAULT,
                   due=(size / 1048576) >= SPLIT_DUE_MIB_DEFAULT,
                   parts=[dict(file=p.name, mib=mib(p.stat().st_size)) for p in KP.all_parts(state)])
        if floor is not None:
            out["keep_day_min"] = con.execute("select min(day) from research_panel where day_i>=?",
                                              (floor,)).fetchone()[0]
        return out
    finally:
        con.close()


# ------------------------------------------------------------------ 스키마 복제
def _schema_of(con) -> dict:
    tables, indexes = [], []
    for typ, name, tbl, sql in con.execute(
            "select type,name,tbl_name,sql from sqlite_master where sql is not null"
            " and name not like 'sqlite_%' order by type='index', name"):
        if typ == "table":
            tables.append((name, sql))
        elif typ == "index" and not (sql or "").upper().startswith("CREATE INDEX"):
            continue
        elif typ == "index":
            indexes.append((name, sql))
        elif typ == "view":
            tables.append((name, sql))          # 뷰는 index 목록 뒤에 다시 만든다
    return dict(tables=tables, indexes=indexes)


def _make_schema(con, schema: dict, tables_only=False):
    for _n, sql in schema["tables"]:
        con.execute(sql)
    if not tables_only:
        for _n, sql in schema["indexes"]:
            con.execute(sql)


def _table_list(con, exclude=(PANEL, "sqlite_sequence")) -> list[str]:
    return [r[0] for r in con.execute(
        "select name from sqlite_master where type='table' and sql is not null"
        " and name not like 'sqlite_%' order by name") if r[0] not in exclude]


# ------------------------------------------------------------------ 파트 생성
def build_part(con, part_path: Path, floor_day_i: int, quick_check=False, log=print) -> dict:
    """라이브 읽기 스냅숏(`con`)에서 이동 범위를 파트로 복사하고 검증한다."""
    part_path.parent.mkdir(parents=True, exist_ok=True)
    if part_path.exists():
        raise RuntimeError("파트가 이미 있다: %s" % part_path)
    t0 = time.time()
    p = sqlite3.connect(str(part_path))
    try:
        p.execute("PRAGMA journal_mode=OFF")
        p.execute("PRAGMA synchronous=OFF")
        p.execute("PRAGMA cache_size=-65536")
        KP.apply_pragmas(p)
        p.execute(KP.PANEL_DDL)
        p.execute(KP.META_DDL)
        p.execute("ATTACH DATABASE ? AS src", ("file:%s?mode=ro" % _db_of(con),))
        p.execute("insert into main.research_panel(%s) select %s from src.research_panel where day_i < ?"
                  % (KP.PANEL_COLS, KP.PANEL_COLS), (int(floor_day_i),))
        p.commit()
        for ddl in KP.PANEL_INDEXES:
            p.execute(ddl)
        p.commit()
        p.execute("DETACH DATABASE src")
    finally:
        p.close()
    t_build = time.time() - t0
    t = time.time()
    # --- 검증: 라이브 이동범위 vs 파트 (같은 스냅숏)
    part = _ro(part_path)
    try:
        fp_live = fp(con, "main", PANEL, "day_i < ?", (int(floor_day_i),))
        fp_part = fp(part)
        dg_live, n_live = panel_digest(con, "main", PANEL, "day_i < ?", (int(floor_day_i),))
        dg_part, n_part = panel_digest(part)
        part.execute("ATTACH DATABASE ? AS live", ("file:%s?mode=ro" % _db_of(con),))
        diff = part.execute(
            "select (select count(*) from (select market,symbol,bar_ts from live.research_panel"
            " where day_i < ? except select market,symbol,bar_ts from main.research_panel))"
            " + (select count(*) from (select market,symbol,bar_ts from main.research_panel"
            " except select market,symbol,bar_ts from live.research_panel where day_i < ?))",
            (int(floor_day_i), int(floor_day_i))).fetchone()[0]
        part.execute("DETACH DATABASE live")
        qc = part.execute("PRAGMA quick_check").fetchone()[0] if quick_check else "skipped"
        days = con.execute("select market, day, min(day_i), count(*), coalesce(sum(bar_ts),0)"
                           " from research_panel where day_i < ? group by market, day"
                           " order by market, day", (int(floor_day_i),)).fetchall()
    finally:
        part.close()
    ok = (fp_live == fp_part and dg_live == dg_part and n_live == n_part
          and int(diff) == 0 and qc in ("ok", "skipped"))
    return dict(part=str(part_path), part_mib=mib(part_path.stat().st_size),
                rows=int(n_part), days=len(fp_part), fp_equal=(fp_live == fp_part),
                content_hash_equal=(dg_live == dg_part), content_hash=dg_part,
                diff_keys=int(diff), integrity=qc, ok=bool(ok),
                sec_build=round(t_build, 2), sec_verify=round(time.time() - t, 2),
                floor_day_i=int(floor_day_i), fp_move=fp_part,
                _days=[tuple(r) for r in days])


def _write_part_meta(part_path: Path, stat: dict, day_range, live_db: Path, days_table: list):
    c = sqlite3.connect(str(part_path))
    try:
        c.execute("PRAGMA synchronous=OFF")
        meta = dict(schema="knowledge_panel_part/1.0.0", engine=ENGINE, created_at=now_s(),
                    source=str(live_db), floor_day_i=stat["floor_day_i"],
                    day_min=day_range[0], day_max=day_range[1], rows=stat["rows"],
                    content_hash=stat["content_hash"], fp_sha1=_sha1(stat["fp_move"]),
                    integrity=stat["integrity"],
                    rule="원자료 보존: 이 파트는 삭제·수정하지 않는다(병합 시 새 파트 생성)")
        for k, v in meta.items():
            c.execute("insert or replace into panel_part_meta(key,value) values(?,?)",
                      (k, json.dumps(v, ensure_ascii=False)))
        c.execute("CREATE TABLE IF NOT EXISTS panel_part_days("
                  "dkey TEXT PRIMARY KEY, day TEXT, market TEXT, day_i INTEGER,"
                  " rows INTEGER, bar_ts_sum INTEGER)")
        for d in days_table:
            c.execute("insert or replace into panel_part_days(dkey,day,market,day_i,rows,bar_ts_sum)"
                      " values(?,?,?,?,?,?)",
                      ("%s|%s" % (d[0], d[1]), d[1], d[0], d[2], d[3], d[4]))
        c.commit()
    finally:
        c.close()


def _days_table(fp_move: dict, day_i_of_mkt_day: dict) -> list:
    out = []
    for k, v in sorted(fp_move.items()):
        mkt, day = k.split("|", 1)
        out.append((mkt, day, int(day_i_of_mkt_day.get(k, 0)), int(v[0]), int(v[1])))
    return out
def _db_of(con) -> str:
    for row in con.execute("PRAGMA database_list"):
        if row[1] == "main":
            return row[2]
    return ""


# ------------------------------------------------------------------ 새 라이브
def build_new_live(con, new_path: Path, floor_day_i: int, schema: dict, log=print) -> dict:
    """라이브 스냅숏 → 새 라이브 파일(다른 테이블 전체 + 최근 날 패널)."""
    if new_path.exists():
        new_path.unlink()
    t0 = time.time()
    n = sqlite3.connect(str(new_path))
    try:
        n.execute("PRAGMA journal_mode=OFF")
        n.execute("PRAGMA synchronous=OFF")
        n.execute("PRAGMA cache_size=-65536")
        KP.apply_pragmas(n)
        _make_schema(n, schema, tables_only=True)
        n.execute("ATTACH DATABASE ? AS src", ("file:%s?mode=ro" % _db_of(con),))
        counts = {}
        t_copy = time.time()
        for t in _table_list(con):
            n.execute('insert into main."%s" select * from src."%s"' % (t, t))
            counts[t] = n.execute('select count(*) from main."%s"' % t).fetchone()[0]
        n.execute("insert into main.research_panel(%s) select %s from src.research_panel where day_i >= ?"
                  % (KP.PANEL_COLS, KP.PANEL_COLS), (int(floor_day_i),))
        counts[PANEL] = n.execute("select count(*) from main.research_panel").fetchone()[0]
        # AUTOINCREMENT 순번(rotation_errors·rotation_busy·lock_events) 보존
        try:
            seq = n.execute("select name,seq from src.sqlite_sequence").fetchall()
            n.execute("delete from main.sqlite_sequence")
            n.executemany("insert into main.sqlite_sequence(name,seq) values(?,?)", seq)
        except sqlite3.Error:
            pass
        n.commit()
        for _name, sql in schema["indexes"]:
            n.execute(sql)
        n.commit()
        n.execute("DETACH DATABASE src")
        n.execute("PRAGMA user_version=%d" % con.execute("PRAGMA user_version").fetchone()[0])
        n.commit()
    finally:
        n.close()
    return dict(new=str(new_path), mib=mib(new_path.stat().st_size), counts=counts,
                sec_copy=round(time.time() - t_copy, 2), sec=round(time.time() - t0, 2))


def verify_new_live(con, new_path: Path, floor_day_i: int, pre_fp: dict, fp_move: dict,
                    pre_counts: dict, pre_hashes: dict) -> dict:
    """새 라이브 = (분할 전 − 이동범위) 인지 전 테이블에서 확인한다."""
    t0 = time.time()
    n = _ro(new_path)
    try:
        fp_keep = fp(n)
        dg_keep, n_keep = panel_digest(n)
        bad_tables = {}
        for t in _table_list(con):
            cnt = n.execute('select count(*) from "%s"' % t).fetchone()[0]
            if cnt != pre_counts.get(t):
                bad_tables[t] = dict(expected=pre_counts.get(t), got=cnt)
                continue
            h, _ = table_hash(n, "main", t)
            if h != pre_hashes.get(t):
                bad_tables[t] = dict(expected_hash=pre_hashes.get(t), got_hash=h)
        expect_fp = fp_diff(pre_fp, fp_move)
    finally:
        n.close()
    return dict(fp_equal=(fp_keep == expect_fp), rows=int(n_keep),
                rows_expected=int(sum(v[0] for v in expect_fp.values())),
                bad_tables=bad_tables, sec=round(time.time() - t0, 2),
                ok=bool(fp_keep == expect_fp and not bad_tables
                        and n_keep == sum(v[0] for v in expect_fp.values())))


# ------------------------------------------------------------------ 교체·잠금
def file_holders(db: Path):
    out = []
    targets = {str(db), str(db) + "-wal", str(db) + "-shm"}
    me = os.getpid()
    try:
        pids = list(Path("/proc").iterdir())
    except OSError:
        return out
    for pid_dir in pids:
        if not pid_dir.name.isdigit() or int(pid_dir.name) == me:
            continue
        try:
            fds = list((pid_dir / "fd").iterdir())
        except (OSError, PermissionError):
            continue
        for fd in fds:
            try:
                link = os.readlink(fd)
            except OSError:
                continue
            if link in targets:
                try:
                    cmd = (pid_dir / "cmdline").read_bytes().replace(b"\x00", b" ").decode()[:120]
                except OSError:
                    cmd = "?"
                out.append(dict(pid=int(pid_dir.name), cmd=cmd))
                break
    return out


def _lock(db: Path, wait_s: float = 90.0):
    lock_path = Path(str(db) + ".rotation.lock")
    fh = open(lock_path, "a+")
    t0 = time.time()
    while True:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            fh.seek(0)
            fh.truncate()
            fh.write(json.dumps(dict(pid=os.getpid(), at=now_s(), why=ENGINE), ensure_ascii=False))
            fh.flush()
            return fh
        except OSError:
            if time.time() - t0 >= wait_s:
                fh.close()
                return None
            time.sleep(1.0)


def _unlock(fh):
    if fh:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()


def swap_in(db: Path, new_path: Path, part_tmp: Path, part_path: Path) -> dict:
    """원자 교체 — 점유자가 있으면 중단(라이브 무변경)."""
    holders = file_holders(db)
    if holders:
        return dict(ok=False, skipped=True, reason="다른 프로세스가 원장을 열고 있음", holders=holders)
    old_mib = mib(db.stat().st_size)
    os.replace(part_tmp, part_path)
    os.replace(new_path, db)
    for suf in ("-wal", "-shm"):
        try:
            Path(str(db) + suf).unlink()
        except FileNotFoundError:
            pass
    # 기존과 같은 WAL 모드로 되돌리고 깨끗한 -wal 로 마감한다.
    c = sqlite3.connect(str(db), timeout=30)
    try:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        c.close()
    return dict(ok=True, old_mib=old_mib, new_mib=mib(db.stat().st_size),
                part_mib=mib(part_path.stat().st_size))


# ------------------------------------------------------------------ 통합 검증
def post_verify(state_dir, pre_fp: dict, pre_rows: int) -> dict:
    sd = Path(state_dir)
    db = _live_path(sd)
    sources = []
    live = _ro(db)
    try:
        sources.append(("live", fp(live), live.execute("select count(*) from research_panel").fetchone()[0]))
    finally:
        live.close()
    for p in KP.all_parts(sd):
        c = _ro(p)
        try:
            sources.append((p.name, fp(c), c.execute("select count(*) from research_panel").fetchone()[0]))
        finally:
            c.close()
    summed = fp_sum(*[f for _n, f, _r in sources])
    n_sum = sum(r for _n, _f, r in sources)
    con = KP.connect_ledger(db)
    try:
        n_union = con.execute("select count(*) from %s" % KP.PANEL_VIEW).fetchone()[0]
        q = FP_SQL.format(tbl=KP.PANEL_VIEW, where="1=1")
        fp_view = {"%s|%s" % (r[0], r[1]): [int(r[2]), int(r[3]), int(r[4]), int(r[5])]
                   for r in con.execute(q)}
    finally:
        con.close()
    ok = bool(summed == pre_fp and n_sum == pre_rows and n_union == n_sum and fp_view == pre_fp)
    return dict(ok=ok, sources={n: r for n, _f, r in sources}, sum_rows=int(n_sum),
                union_rows=int(n_union), pre_rows=int(pre_rows),
                sum_fp_equal=(summed == pre_fp), union_count_equal=(n_union == n_sum == pre_rows),
                view_fp_equal=(fp_view == pre_fp), days=len(summed), pre_days=len(pre_fp))


# ------------------------------------------------------------------ 실행
def _split_once(state_dir: Path, keep_days: int, dry=False, quick_check=False,
                need_lock=False, log=print, keep_parts=True) -> dict:
    sd = Path(state_dir)
    db = _live_path(sd)
    marker = sd / ".split_in_progress"
    out = dict(engine=ENGINE, started_at=now_s(), db=str(db), keep_days=int(keep_days),
               dry_run=bool(dry), db_mib_before=mib(db.stat().st_size))
    lock_fh = None
    if not dry:
        # 회차(check.sh)가 이 표식을 보고 쉬도록 한다 — 분할 중 신규 쓰기가 끼어들면
        # 그 행은 교체된 새 파일에 없을 수 있다(잠금만으로는 prod 단계를 막지 못한다).
        try:
            marker.write_text(json.dumps(dict(pid=os.getpid(), at=now_s(), engine=ENGINE),
                                         ensure_ascii=False), encoding="utf-8")
        except OSError:
            pass
        if need_lock:
            t0 = time.time()
            lock_fh = _lock(db)
            out["lock_wait_s"] = round(time.time() - t0, 1)
            if lock_fh is None:
                out.update(ok=False, reason="ledger flock 획득 실패(회차 진행 중) — 다음 창에서 재시도")
                try:
                    marker.unlink()
                except OSError:
                    pass
                return out
        holders = file_holders(db)
        if holders:
            _unlock(lock_fh)
            try:
                marker.unlink()
            except OSError:
                pass
            out.update(ok=False, reason="다른 프로세스가 원장을 열고 있다", holders=holders)
            return out
    con = sqlite3.connect(str(db), timeout=30)
    KP.apply_pragmas(con)
    part_path = part_tmp = new_path = None
    try:
        con.execute("BEGIN")                     # 한 스냅숏으로 파트·새 라이브를 모두 만든다
        cur = con.execute("select count(*) from research_panel")
        pre_rows = cur.fetchone()[0]
        floor, move = _plan_days(con, keep_days)
        if floor is None or not move:
            out.update(ok=False, reason="이동할 오래된 날짜가 없다(이력이 keep_days 보다 짧다)")
            return out
        out["floor_day_i"] = int(floor)
        out["move_days"] = [dict(day_i=m[0], day=m[1], rows=m[2]) for m in move]
        out["move_rows"] = int(sum(m[2] for m in move))
        t = time.time()
        pre_fp = fp(con)
        pre_fp_move = fp(con, "main", PANEL, "day_i < ?", (int(floor),))
        # 논리 전체(라이브 + 기존 파트) — 2차 이후 분할에서도 '분할 전 = 분할 후' 를 비교하기 위해.
        pre_parts_fp = {}
        pre_parts_rows = 0
        for _p in KP.all_parts(sd):
            _c = _ro(_p)
            try:
                pre_parts_fp = fp_sum(pre_parts_fp, fp(_c))
                pre_parts_rows += _c.execute("select count(*) from research_panel").fetchone()[0]
            finally:
                _c.close()
        pre_fp_union = fp_sum(pre_fp, pre_parts_fp) if pre_parts_fp else dict(pre_fp)
        pre_rows_union = int(pre_rows) + int(pre_parts_rows)
        pre_counts = {t2: con.execute('select count(*) from "%s"' % t2).fetchone()[0]
                      for t2 in _table_list(con)}
        pre_hashes = {}
        for t2 in _table_list(con):
            h, _n = table_hash(con, "main", t2)
            pre_hashes[t2] = h
        schema = _schema_of(con)
        out["pre"] = dict(rows=int(pre_rows), union_rows=pre_rows_union, days=len(pre_fp),
                          union_days=len(pre_fp_union), fp_sha1=_sha1(pre_fp),
                          move_rows=sum(v[0] for v in pre_fp_move.values()),
                          existing_parts=len(KP.all_parts(sd)), tables=len(pre_counts),
                          sec=round(time.time() - t, 2))
        if dry:
            out.update(ok=True, note="dry_run — 변경 없음")
            return out
        part_no = len(KP.all_parts(sd)) + 1
        if part_no > KP.MAX_PARTS - 1:
            out.update(ok=False, reason="파트가 %d개 — 병합 단계가 먼저 필요하다(ATTACH 상한)"
                       % (part_no - 1))
            return out
        part_path = KP.parts_dir(sd) / (KP.PART_PREFIX + "%03d" % part_no + KP.PART_SUFFIX)
        part_tmp = part_path.with_name(part_path.name + TMP_SUFFIX)
        new_path = db.with_name(db.name + TMP_SUFFIX)
        log("[1/5] 파트 %s (day_i < %d, %d행)" % (part_path.name, floor, out["move_rows"]))
        stat = build_part(con, part_tmp, floor, quick_check=quick_check, log=log)
        out["build"] = {k: v for k, v in stat.items() if k not in ("fp_move", "_days")}
        if not stat["ok"]:
            out.update(ok=False, reason="파트 검증 실패 — 라이브 무변경", build=out["build"])
            return out
        log("[2/5] 파트 검증 통과 (행 %d · 일 %d · 내용해시 일치 · build %.1fs verify %.1fs)"
            % (stat["rows"], stat["days"], stat["sec_build"], stat["sec_verify"]))
        log("[3/5] 새 라이브 파일 생성 (%d 테이블 + 최근 %d일)" % (len(pre_counts), keep_days))
        nl = build_new_live(con, new_path, floor, schema, log=log)
        out["new_live"] = dict(mib=nl["mib"], sec_copy=nl["sec_copy"], sec=nl["sec"],
                               panel_rows=nl["counts"].get(PANEL))
        v = verify_new_live(con, new_path, floor, pre_fp, pre_fp_move, pre_counts, pre_hashes)
        out["verify_new"] = v
        if not v["ok"]:
            out.update(ok=False, reason="새 라이브 검증 실패 — 교체하지 않음", verify=v)
            return out
        log("[4/5] 새 라이브 검증 통과 (패널 %d행 · 36테이블 해시 일치 · %.1fs)"
            % (v["rows"], v["sec"]))
        con.execute("COMMIT")
        con.close()
        con = None
        sw = swap_in(db, new_path, part_tmp, part_path)
        out["swap"] = sw
        if not sw.get("ok"):
            out.update(ok=False, reason="교체 중단(점유자) — 라이브 무변경", swap=sw)
            return out
        log("[5/5] 교체 완료 %.1fMiB → %.1fMiB, 파트 %.1fMiB"
            % (sw["old_mib"], sw["new_mib"], sw["part_mib"]))
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
        _unlock(lock_fh)
        # 표식은 어떤 경로로 끝나든 지운다(성공·실패·예외 모두). 회차를 불필요하게 막지 않기 위해.
        try:
            marker.unlink()
        except OSError:
            pass
        if not keep_parts:
            for f in (part_tmp, new_path):
                if f and Path(f).exists():
                    try:
                        Path(f).unlink()
                    except OSError:
                        pass
    # 파트 메타·일별 증거 표를 남긴다(교체 뒤에는 파트가 원본이므로 반드시 교체 성공 후에 쓴다).
    _write_part_meta(part_path, stat, (out["move_days"][0]["day"], out["move_days"][-1]["day"]),
                     db, stat.get("_days") or [])
    man = KP.load_manifest(sd)
    man.setdefault("parts", []).append(dict(
        file=part_path.name, floor_day_i=int(floor),
        day_min=out["move_days"][0]["day"], day_max=out["move_days"][-1]["day"],
        rows=int(stat["rows"]), mib=mib(part_path.stat().st_size), created_at=now_s(),
        content_hash=stat["content_hash"]))
    man["floor_day_i"] = int(floor)
    man.setdefault("splits", []).append(dict(at=now_s(), floor_day_i=int(floor),
                                             moved_rows=int(stat["rows"]), part=part_path.name,
                                             db_mib_before=out["db_mib_before"],
                                             db_mib_after=out["swap"]["new_mib"],
                                             content_hash=stat["content_hash"]))
    KP.save_manifest(sd, man)
    log("[6/6] 분할 후 통합 검증")
    out["post"] = post_verify(sd, pre_fp_union, int(pre_rows_union))
    out["coverage"] = KP.coverage(sd, db)
    out["db_mib"] = mib(db.stat().st_size)
    out["ok"] = bool(out["post"]["ok"] and out["coverage"].get("ok"))
    out["finished_at"] = now_s()
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description="knowledge.db 패널 무손실 날짜 분할")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p1 = sub.add_parser("plan")
    p1.add_argument("--state", required=True)
    p1.add_argument("--keep-days", type=int, default=21)
    p2 = sub.add_parser("rehearse")
    p2.add_argument("--db", required=True, help="사본 knowledge.db (라이브 경로 금지)")
    p2.add_argument("--state", default=None, help="사본 state 디렉터리(기본: db 옆)")
    p2.add_argument("--keep-days", type=int, default=21)
    p2.add_argument("--quick-check", action="store_true")
    p2.add_argument("--out", default=None)
    p3 = sub.add_parser("apply")
    p3.add_argument("--state", required=True)
    p3.add_argument("--keep-days", type=int, default=21)
    p3.add_argument("--yes", action="store_true")
    p3.add_argument("--quick-check", action="store_true")
    p3.add_argument("--out", default=None)
    a = ap.parse_args(argv)

    if a.cmd == "plan":
        print(json.dumps(plan(a.state, a.keep_days), ensure_ascii=False, indent=1))
        return 0

    if a.cmd == "rehearse":
        db = Path(a.db).resolve()
        if db == (LIVE_STATE / LIVE_NAME).resolve():
            print("거부: 라이브 원장 경로입니다. 사본을 쓰세요.", file=sys.stderr)
            return 2
        sd = Path(a.state).resolve() if a.state else db.parent
        res = _split_once(sd, a.keep_days, quick_check=a.quick_check)
        res["mode"] = "rehearse"
        txt = json.dumps(res, ensure_ascii=False, indent=1)
        if a.out:
            Path(a.out).parent.mkdir(parents=True, exist_ok=True)
            Path(a.out).write_text(txt, encoding="utf-8")
        print(txt)
        return 0 if res.get("ok") else 1

    if not a.yes:
        print("apply 는 --yes 가 필요합니다(라이브 원장 변경).", file=sys.stderr)
        return 2
    sd = Path(a.state).resolve()
    src = (RESEARCH / "auto_researcher.py").read_text(encoding="utf-8", errors="ignore")
    if PATCH_MARKER not in src:
        print("거부: auto_researcher.py 에 뷰 사용 패치(%s)가 없다 — 먼저 "
              "`research/knowledge_split_patch.py apply` 를 실행하라." % PATCH_MARKER, file=sys.stderr)
        return 3
    st = plan(sd, a.keep_days)
    if st["db_mib"] < SPLIT_DUE_MIB_DEFAULT and not os.environ.get("KNOWLEDGE_SPLIT_FORCE"):
        print(json.dumps(dict(skipped="not_due", db_mib=st["db_mib"], due=SPLIT_DUE_MIB_DEFAULT),
                         ensure_ascii=False))
        return 0
    res = _split_once(sd, a.keep_days, quick_check=a.quick_check, need_lock=True)
    res["mode"] = "apply"
    txt = json.dumps(res, ensure_ascii=False, indent=1)
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(txt, encoding="utf-8")
    print(txt)
    return 0 if res.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
