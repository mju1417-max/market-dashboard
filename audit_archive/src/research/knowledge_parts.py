#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/knowledge_parts.py — 자가발전 연구 원장(knowledge.db) **패널 이력 파트** 접속 헬퍼.

왜 필요한가
  `knowledge.db` 의 `research_panel` 은 하루 ~11MiB(2.5만 행×~360B)씩 커져 2026-12-25 전후
  단일 파일 512MiB 한도에 닿는다(us_1m.db 가 512.0MiB 에서 `disk I/O error` 로 멈춘 실측이 있다).
  그런데 DEV 창은 **확장 창**이라(`maybe_roll_split`: "DEV = 처음 시작일 ~ 새 홀드아웃 직전일까지 전부")
  오래된 날도 계속 평가에 쓰인다 → **행을 지우지 않고** 오래된 날을 파트 DB 로 옮기고,
  읽는 쪽이 라이브+파트를 **하나의 논리 테이블**로 보게 해야 한다.

구조(기존 `research/ob_history.py`·`research/kr_history.py` 와 같은 방식)
  · 라이브: `state/knowledge.db` 의 `research_panel` — **최근 날짜 구간**만 남는다.
  · 파트:   `state/knowledge_parts/knowledge_panel_NNN.db` — 각각 `research_panel` 과 **같은 스키마**,
            서로 겹치지 않는 날짜 구간. 파트 안 `panel_part_meta` 에 구간·행수·일별 해시·생성시각을 남긴다.
  · 읽기:   `connect_ledger()` / `ensure_views()` 가 파트를 ATTACH 하고 **TEMP VIEW `research_panel_all`**
            (라이브 UNION ALL 파트) 을 만든다. 파트가 없으면 뷰는 라이브와 완전히 같은 결과다(무해).
            쓰기(INSERT/DELETE/DDL)는 지금처럼 `research_panel`(라이브) 로만 간다.

불변식(중요)
  ① 라이브 최소 날짜 > 모든 파트의 최대 날짜 (날짜 구간 비중복 → UNION ALL 이 중복을 만들 수 없다).
     `repanel(start='db')` 처럼 과거를 라이브로 다시 적재하면 ①이 깨진다 → `split_floor_day_i()` 를
     시작 하한으로 넘겨야 한다(2026-12-13 분할 설계에서 auto_researcher.repanel 에 반영).
  ② 파트 파일은 **삭제·수정하지 않는다**(원자료 보존 원칙). 병합이 필요하면 새 파트를 만들고
     기존 파트를 `_merged_` 로 이름만 바꿔 보존한다.

사용
  python3 research/knowledge_parts.py --state <state_dir> status
  python3 research/knowledge_parts.py --state <state_dir> coverage
  python3 research/knowledge_parts.py --state <state_dir> digest
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
from pathlib import Path

WS = Path("/workspace")
PARTS_SUBDIR = "knowledge_parts"
PART_PREFIX = "knowledge_panel_"
PART_SUFFIX = ".db"
PANEL_TABLE = "research_panel"
PANEL_VIEW = "research_panel_all"
ARCHIVE_TABLE = "research_panel_archive"
MANIFEST = "manifest.json"
MAX_PARTS = 9                     # SQLite ATTACH 기본 상한(10) - 1

PANEL_DDL = """CREATE TABLE IF NOT EXISTS research_panel(
  market      TEXT NOT NULL,
  symbol      TEXT NOT NULL,
  bar_ts      INTEGER NOT NULL,
  day         TEXT NOT NULL,
  day_i       INTEGER NOT NULL,
  tod         INTEGER NOT NULL,
  price       REAL NOT NULL,
  f0 REAL, f1 REAL, f2 REAL, f3 REAL, f4 REAL, f5 REAL, f6 REAL, f7 REAL, f8 REAL,
  f9 REAL, f10 REAL, f11 REAL, f12 REAL, f13 REAL, f14 REAL, f15 REAL, f16 REAL, f17 REAL,
  lab         INTEGER NOT NULL,
  net_d0      REAL,
  code_d0     TEXT,
  fwd_max     REAL,
  panel_version TEXT NOT NULL,
  inserted_at TEXT NOT NULL,
  PRIMARY KEY(market, symbol, bar_ts)
)"""

PANEL_INDEXES = (
    "CREATE INDEX IF NOT EXISTS ix_panel_day ON research_panel(market, day_i, bar_ts)",
    "CREATE INDEX IF NOT EXISTS ix_panel_ts  ON research_panel(market, bar_ts)",
    "CREATE INDEX IF NOT EXISTS ix_panel_market_day ON research_panel(market, day_i, day)",
)

META_DDL = """CREATE TABLE IF NOT EXISTS panel_part_meta(
  key TEXT PRIMARY KEY, value TEXT NOT NULL)"""

PANEL_COLS = ("market,symbol,bar_ts,day,day_i,tod,price,"
              + ",".join("f%d" % i for i in range(18))
              + ",lab,net_d0,code_d0,fwd_max,panel_version,inserted_at")


# ---------------------------------------------------------------- 경로·목록
def state_dir_of(db_path) -> Path:
    return Path(db_path).resolve().parent


def parts_dir(state_dir) -> Path:
    return Path(state_dir) / PARTS_SUBDIR


def parts(state_dir, max_parts: int = MAX_PARTS) -> list[Path]:
    d = parts_dir(state_dir)
    if not d.is_dir():
        return []
    ps = sorted(d.glob(PART_PREFIX + "*" + PART_SUFFIX))
    ps = [p for p in ps if not p.name.startswith(PART_PREFIX + "_")]
    return ps[:max_parts] if max_parts else ps


def all_parts(state_dir) -> list[Path]:
    """ATTACH 상한과 무관한 전체 파트(순차 조회·검증용)."""
    d = parts_dir(state_dir)
    if not d.is_dir():
        return []
    return [p for p in sorted(d.glob(PART_PREFIX + "*" + PART_SUFFIX))
            if not p.name.startswith(PART_PREFIX + "_")]


def manifest_path(state_dir) -> Path:
    return parts_dir(state_dir) / MANIFEST


def load_manifest(state_dir) -> dict:
    p = manifest_path(state_dir)
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return {"schema": "knowledge_parts/1.0.0", "parts": [], "splits": []}


def save_manifest(state_dir, man: dict):
    p = manifest_path(state_dir)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(man, ensure_ascii=False, indent=1, sort_keys=True), encoding="utf-8")
    os.replace(tmp, p)


# ---------------------------------------------------------------- ATTACH/뷰
def apply_pragmas(con: sqlite3.Connection):
    """예약 샌드박스의 TMPDIR(tmpfs 128MB)이 작아 정렬·GROUP BY 임시파일이
    `database or disk is full` 로 터진다 — 임시 저장소를 메모리로 둔다(기존 엔진과 같은 대응)."""
    for p in ("PRAGMA temp_store=MEMORY", "PRAGMA busy_timeout=30000"):
        try:
            con.execute(p)
        except sqlite3.Error:
            pass
    return con


def _view_sql(aliases) -> str:
    """라이브 + 파트를 하나로. 날짜 구간이 겹치지 않는다는 불변식① 아래의 UNION ALL."""
    sel = "SELECT " + PANEL_COLS + " FROM main." + PANEL_TABLE
    sql = [sel]
    for a in aliases:
        sql.append("SELECT " + PANEL_COLS + " FROM %s.%s" % (a, PANEL_TABLE))
    return "CREATE TEMP VIEW %s AS\n%s" % (PANEL_VIEW, "\nUNION ALL\n".join(sql))


def missing_parts(state_dir) -> list[str]:
    """manifest 에 기록된 파트 파일 중 **없는 것** — 사라진 파트를 조용히 무시하지 않기 위한 검사."""
    sd = Path(state_dir)
    man = load_manifest(sd)
    have = {p.name for p in all_parts(sd)}
    out = []
    for rec in (man.get("parts") or []):
        name = rec.get("file") if isinstance(rec, dict) else None
        if name and name not in have:
            out.append(name)
    return out


def attach(con: sqlite3.Connection, ps, readonly=True) -> list[str]:
    aliases = []
    for i, p in enumerate(ps):
        if not Path(p).exists():
            continue
        alias = "p%d" % i
        uri = ("file:%s?mode=ro" % p) if readonly else str(p)
        con.execute("ATTACH DATABASE ? AS %s" % alias, (uri,))
        aliases.append(alias)
    return aliases


def ensure_views(con: sqlite3.Connection, state_dir, readonly_parts=True):
    """파트를 붙이고 TEMP VIEW `research_panel_all` 을 만든다.

    파트가 없으면 `research_panel` 과 **완전히 같은** 단일 소스 뷰를 만든다(동작 무변경).
    파트 파일이 있는데 ATTACH/뷰 생성이 실패하면 **조용히 넘어가지 않고 예외**를 낸다
    (라이브만 읽어 행을 적게 세는 조용한 결함 방지).
    """
    ps = parts(state_dir)
    allp = all_parts(state_dir)
    if len(allp) > len(ps):
        raise RuntimeError("knowledge_parts: 파트 %d개 > ATTACH 상한 %d — 병합 단계가 먼저 필요하다"
                           % (len(allp), len(ps)))
    gone = missing_parts(state_dir) if allp or load_manifest(state_dir).get("parts") else []
    if gone:
        raise RuntimeError("knowledge_parts: manifest 파트가 없다 %s — 라이브만 읽으면 행이 모자란다"
                           % gone)
    aliases = []
    if ps:
        aliases = attach(con, ps, readonly=readonly_parts)
        if len(aliases) != len(ps):
            raise RuntimeError("knowledge_parts: 파트 ATTACH 실패 (%d/%d)" % (len(aliases), len(ps)))
    # TEMP VIEW 는 임시 DB 만 건드리지만, query_only=1 이면 `attempt to write a readonly database`.
    qo = None
    try:
        qo = con.execute("PRAGMA query_only").fetchone()[0]
    except sqlite3.Error:
        qo = None
    if qo:
        con.execute("PRAGMA query_only=OFF")
    try:
        try:
            con.execute("DROP VIEW IF EXISTS temp." + PANEL_VIEW)
        except sqlite3.Error:
            pass
        con.execute(_view_sql(aliases))
    finally:
        if qo:
            try:
                con.execute("PRAGMA query_only=ON")
            except sqlite3.Error:
                pass
    # 2026-12-13: `PRAGMA <schema>.query_only` 는 스키마가 아니라 **연결 전체**를 읽기전용으로 만든다
    #   (실측: 쓰기 연결에서 install 직후 `attempt to write a readonly database`). 파트는 이미
    #   `mode=ro` 로 붙였으므로 여기서 query_only 를 만질 필요가 없다.
    return aliases


def state_dir_of_conn(con: sqlite3.Connection):
    """연결의 main DB 경로 → state 디렉터리."""
    try:
        for row in con.execute("PRAGMA database_list"):
            if row[1] == "main" and row[2]:
                return Path(row[2]).resolve().parent
    except sqlite3.Error:
        pass
    return None


def install_panel_shadow(con: sqlite3.Connection, state_dir, readonly_parts=True):
    """파트가 있으면 **`research_panel` 이라는 이름의 TEMP VIEW** 를 깔아 라이브+파트를 합친다.

    SQLite 이름 해석은 temp 를 먼저 보므로, 같은 이름의 main 테이블을 뷰가 가린다. 그래서
      · 기존 SELECT 문은 **한 줄도 고치지 않고** 전체 이력을 읽는다(누락 위험 0).
      · 반대로 쓰기(INSERT/DELETE)는 `main.research_panel` 로 **명시해야** 한다(아니면 오류 —
        조용한 쓰기 실패가 아니라 즉시 실패다).
    파트가 없으면 아무것도 하지 않고 `None` 을 돌려준다(동작 무변경).
    """
    sd = Path(state_dir) if state_dir else None
    if sd is None:
        return None
    ps = parts(sd)
    if not ps:
        return None
    allp = all_parts(sd)
    if len(allp) > len(ps):
        raise RuntimeError("knowledge_parts: 파트 %d개 > ATTACH 상한 %d — 병합 단계가 먼저 필요하다"
                           % (len(allp), len(ps)))
    gone = missing_parts(sd)
    if gone:
        raise RuntimeError("knowledge_parts: manifest 파트가 없다 %s — 라이브만 읽으면 행이 모자란다"
                           % gone)
    have = {row[1]: row[2] for row in con.execute("PRAGMA database_list")}
    have_paths = {str(Path(v).resolve()): k for k, v in have.items() if v}
    aliases = []
    for i, p in enumerate(ps):
        alias = "kp%d" % i
        if alias in have:
            aliases.append(alias)
            continue
        prev = have_paths.get(str(Path(p).resolve()))
        if prev:
            aliases.append(prev)
            continue
        con.execute("ATTACH DATABASE ? AS %s" % alias,
                    (("file:%s?mode=ro" % p) if readonly_parts else str(p),))
        aliases.append(alias)
    if len(aliases) != len(ps):
        raise RuntimeError("knowledge_parts: 파트 ATTACH 실패 (%d/%d)" % (len(aliases), len(ps)))
    sql = ["SELECT " + PANEL_COLS + " FROM main." + PANEL_TABLE]
    for a in aliases:
        sql.append("SELECT " + PANEL_COLS + " FROM %s.%s" % (a, PANEL_TABLE))
    qo = None
    try:
        qo = con.execute("PRAGMA query_only").fetchone()[0]
    except sqlite3.Error:
        qo = None
    if qo:
        con.execute("PRAGMA query_only=OFF")
    try:
        con.execute("DROP VIEW IF EXISTS temp.%s" % PANEL_TABLE)
        con.execute("CREATE TEMP VIEW %s AS\n%s" % (PANEL_TABLE, "\nUNION ALL\n".join(sql)))
    finally:
        if qo:
            try:
                con.execute("PRAGMA query_only=ON")
            except sqlite3.Error:
                pass
    return dict(parts=[str(p) for p in ps], aliases=aliases)


def connect_ledger(db_path, rw=False, parts_dir_override=None):
    """knowledge.db 접속 + 파트/뷰 준비. 읽기 전용이면 `mode=ro`.

    쓰기(rw=True)는 라이브 테이블에만 쓴다(파트는 붙이되 query_only 로 잠근다).
    """
    db_path = str(db_path)
    if rw:
        con = sqlite3.connect(db_path, timeout=30)
        con.execute("PRAGMA busy_timeout=30000")
    else:
        con = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True, timeout=30)
        con.execute("PRAGMA busy_timeout=30000")
    apply_pragmas(con)
    sd = Path(parts_dir_override) if parts_dir_override else state_dir_of(db_path)
    ensure_views(con, sd)
    # 같은 연결에서도 소비자가 `research_panel`(무접두)을 쓰면 합성뷰를 보도록 이름까지 덮어준다.
    #   (rw 연결에서는 쓰기를 `main.research_panel` 로 명시해야 한다 — 패치된 엔진과 같은 계약)
    install_panel_shadow(con, sd)
    return con


def scan_each(state_dir, sql: str, params=(), sources="live+parts", db_name=None):
    """파트를 하나씩 순차 조회(ATTACH 상한 초과 이력용). `{t}` 는 테이블명으로 치환."""
    sd = Path(state_dir)
    db = Path(db_name) if db_name else sd / "knowledge.db"
    files = [db] + (all_parts(sd) if sources == "live+parts" else [])
    out = []
    for f in files:
        c = sqlite3.connect("file:%s?mode=ro" % f, uri=True, timeout=60)
        try:
            apply_pragmas(c)
            out.append((str(f), c.execute(sql.format(t=PANEL_TABLE), params).fetchall()))
        finally:
            c.close()
    return out


# ---------------------------------------------------------------- 상태·검증
def _panel_stat(con, table="research_panel", schema="main"):
    row = con.execute(
        "select count(*), coalesce(min(day),''), coalesce(max(day),''), "
        "coalesce(min(day_i),0), coalesce(max(day_i),0) from %s.%s" % (schema, table)
    ).fetchone()
    return dict(rows=int(row[0]), day_min=row[1], day_max=row[2], day_i_min=int(row[3]), day_i_max=int(row[4]))


def day_hashes(con, schema="main", table="research_panel", where="1=1", args=()):
    """일별 (행수, bar_ts 합, 라벨 합, net 합, 특징 라운드합) 지문 — 분할 전후 무손실 비교용."""
    sums = ", ".join("coalesce(round(sum(f%d),3),0)" % i for i in range(18))
    q = ("select market, day, count(*), coalesce(sum(bar_ts),0), coalesce(sum(lab),0), "
         "coalesce(round(sum(net_d0),3),0), " + sums +
         " from %s.%s where %s group by market, day order by market, day" % (schema, table, where))
    out = {}
    for r in con.execute(q, args):
        out["%s|%s" % (r[0], r[1])] = [int(r[2]), int(r[3]), int(r[4]), float(r[5])] + [float(x) for x in r[6:]]
    return out


def key_hash(con, schema="main", table="research_panel", where="1=1", args=()):
    """키 집합 해시(market:symbol:bar_ts) — 중복/누락 검출용."""
    h = hashlib.sha1()
    n = 0
    cur = con.execute("select market, symbol, bar_ts from %s.%s where %s order by market, symbol, bar_ts"
                      % (schema, table, where), args)
    for m, s, t in cur:
        h.update(("%s:%s:%d|" % (m, s, t)).encode())
        n += 1
    return h.hexdigest(), n


def union_day_hashes(con, where="1=1", args=()):
    sums = ", ".join("coalesce(round(sum(f%d),3),0)" % i for i in range(18))
    q = ("select market, day, count(*), coalesce(sum(bar_ts),0), coalesce(sum(lab),0), "
         "coalesce(round(sum(net_d0),3),0), " + sums +
         " from %s where %s group by market, day order by market, day" % (PANEL_VIEW, where))
    return {"%s|%s" % (r[0], r[1]): [int(r[2]), int(r[3]), int(r[4]), float(r[5])] + [float(x) for x in r[6:]]
            for r in con.execute(q, args)}


def coverage(state_dir, db_path=None) -> dict:
    """구간 비중복(불변식①) + 논리 행수 = 라이브+파트 합 검사. 조용한 누락/중복을 잡는다."""
    sd = Path(state_dir)
    db = Path(db_path) if db_path else sd / "knowledge.db"
    rec = dict(live=None, parts=[], problems=[], sum_rows=None, union_rows=None, ok=None)
    man = load_manifest(sd)
    missing = missing_parts(sd)
    if missing:
        rec["problems"].append("manifest 파트 누락: %s" % missing)
    con = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=30)
    try:
        rec["live"] = _panel_stat(con)
        total = rec["live"]["rows"]
        live_min_i = rec["live"]["day_i_min"] if rec["live"]["rows"] else None
        for p in all_parts(sd):
            c2 = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=30)
            try:
                st = _panel_stat(c2)
            finally:
                c2.close()
            st["file"] = p.name
            rec["parts"].append(st)
            total += st["rows"]
            if live_min_i is not None and st["rows"] and st["day_i_max"] >= live_min_i:
                rec["problems"].append("구간 중복: %s day_i_max=%s >= live min=%s"
                                       % (p.name, st["day_i_max"], live_min_i))
        rec["sum_rows"] = total
        con.close()
        con = None
        try:
            con = connect_ledger(db)
            rec["union_rows"] = con.execute("select count(*) from %s" % PANEL_VIEW).fetchone()[0]
        except Exception as exc:
            rec["problems"].append("연결/뷰: %s: %s" % (type(exc).__name__, str(exc)[:200]))
            rec["union_rows"] = None
        finally:
            if con is not None:
                con.close()
        rec["ok"] = (not rec["problems"]) and rec["sum_rows"] == rec["union_rows"]
    finally:
        try:
            con.close()
        except Exception:
            pass
    return rec


def status(state_dir, db_path=None) -> dict:
    sd = Path(state_dir)
    db = Path(db_path) if db_path else sd / "knowledge.db"
    out = dict(db=str(db), db_mib=round(Path(db).stat().st_size / 1048576, 2) if Path(db).exists() else None,
               wal_mib=(round(Path(str(db) + "-wal").stat().st_size / 1048576, 2)
                        if Path(str(db) + "-wal").exists() else 0.0),
               parts_dir=str(parts_dir(sd)), parts=[], manifest=load_manifest(sd))
    for p in all_parts(sd):
        out["parts"].append(dict(file=p.name, mib=round(p.stat().st_size / 1048576, 2),
                                 mtime=p.stat().st_mtime))
    out["parts_mib"] = round(sum(x["mib"] for x in out["parts"]), 2)
    try:
        out["coverage"] = coverage(sd, db)
    except Exception as exc:
        out["coverage"] = dict(ok=False, error="%s: %s" % (type(exc).__name__, exc))
    return out


def split_floor_day_i(state_dir) -> int | None:
    """라이브로 다시 적재하면 안 되는 경계(파트에 있는 가장 최근 day_i). 없으면 None."""
    man = load_manifest(state_dir)
    fl = man.get("floor_day_i")
    if fl:
        return int(fl)
    mx = None
    for p in all_parts(state_dir):
        try:
            c = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=10)
            v = c.execute("select max(day_i) from research_panel").fetchone()[0]
            c.close()
            if v is not None and (mx is None or v > mx):
                mx = int(v)
        except sqlite3.Error:
            continue
    return mx


def main(argv=None):
    ap = argparse.ArgumentParser(description="knowledge.db 패널 파트 상태·검증")
    ap.add_argument("--state", required=True, help="예약 state 디렉터리 (knowledge.db 가 있는 곳)")
    ap.add_argument("cmd", nargs="?", default="status", choices=["status", "coverage", "digest"])
    a = ap.parse_args(argv)
    sd = Path(a.state)
    if a.cmd == "digest":
        con = connect_ledger(sd / "knowledge.db")
        d = union_day_hashes(con)
        h = hashlib.sha1(json.dumps(d, sort_keys=True).encode()).hexdigest()[:16]
        con.close()
        print(json.dumps(dict(days=len(d), digest=h), ensure_ascii=False))
        return 0
    print(json.dumps(status(sd) if a.cmd == "status" else coverage(sd),
                     ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
