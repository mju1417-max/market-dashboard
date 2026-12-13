#!/usr/bin/env python3
"""3시장 1분봉 DB 자동 분할·무손실 검증 (0원 Python, 2026-12-08 정욱님 위임 #39620).

목표
  · `upbit_1m.db` / `kr_1m.db` / `us_1m.db` 는 **파일 1개 512MiB 상한**(ulimit -f)이다.
    상한에 닿으면 수집이 `disk I/O error` 로 멈춘다(2026-11-24 US 사고).
  · 임계치(기본 400MiB)를 넘은 시장을 **최근 K영업일만 라이브에 남기고** 나머지를
    `state/archive/<시장>_hist_pre<cutoff>_<stamp>.db` 파트로 옮긴다.
  · 절차는 A195_CLOSURE.json 6단계와 같은 경계를 지킨다:
     1) 수집기 유휴 확인(다음 예약 회차까지 여유 + 마지막 하트비트 종료 후 확인) → 쓰기 차단
     2) main(+wal/shm) 을 같은 시점 사본으로 보존(snapshot) 후 원본 불변 확인
     3) key/payload/receipt **합집합(UNION)** 검증 — 일자별 (행수·지문) + 키 EXCEPT
     4) 새 라이브 = 단일 파일 산출물, 논리 뷰 전 행과 비교
     5) 원자 교체 후 fresh read 로 행수/최소·최대 시각 확인, 불일치 시 **즉시 rollback**
     6) 분할 사실·cutoff·행수·지문을 매니페스트에 기록
  · 원본 아카이브·절체 전 사본은 검증 전에 지우지 않는다.

시장별 차이(어댑터)
  · UP : key=`market`, ts=`ts_utc`(TEXT ISO UTC), 일자=KST, WAL, 24시간 수집, 매니페스트 parts
  · KR : key=`symbol`, ts=`ts_utc`(INTEGER epoch), 일자=KST, DELETE, 장중만, 매니페스트 parts
  · US : key=`symbol`, ts=`ts_utc`(INTEGER epoch), 일자=ET(세션), DELETE, extra `partial_minutes`

확장(2026-12-12 정욱님 "싹다 500언더로해서 연속되게해")
  · 2026-12-13: p108 연구 원장 `p108_engine.db`(p108)도 편입한다 — 전용 엔진
    `research/p108_split.py` 로 위임(최근 21일 라이브 + 45일/390MiB 파트, 삭제 없음).
  · 호가 `upbit_ob_hf.db`(ob)·마이크로구조 `upbit_micro.db`(micro)도 같은 7단계로 분할한다.
    스키마가 달라(`ob_hf`/`snaps`/`meta`, `micro_5m`/`micro_runs`/`micro_meta`) 규칙은
    `research/db_rotate_parts.py` 어댑터에 있고, 이 파일이 유일한 진입점으로 위임한다:
      --market ob|micro   → db_rotate_parts 로 위임
      --market p108       → p108_split 로 위임
      --market all        → 3시장 + ob + micro + p108 을 모두 '다음 단계' 하나씩

사용
  python3 research/db_auto_rotate_3m.py --market kr --phase all --apply
  python3 research/db_auto_rotate_3m.py --market all --phase plan          # 임계치 점검만
  python3 research/db_auto_rotate_3m.py --market ob --phase plan           # 호가 DB 점검
  python3 research/db_auto_rotate_3m.py --selftest                        # 격리 합성 DB 자체시험
  옵션: --base DIR(격리 리허설), --keep-days N, --threshold-mib N, --force, --json
"""
from __future__ import annotations

import argparse
import errno
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
ROOT = Path("/workspace")
WORK_ROOT = ROOT / "research" / "db_rotate_3m"
# SQLite 임시 b-tree 는 128MB tmpfs(/tmp)를 넘기면 'disk is full' 이 난다(p88 실측).
os.environ.setdefault("SQLITE_TMPDIR", str(ROOT / ".sqltmp"))
(ROOT / ".sqltmp").mkdir(parents=True, exist_ok=True)
KST = timezone(timedelta(hours=9))
ET = ZoneInfo("America/New_York")
LIMIT_MIB = 512.0
DEFAULT_THRESHOLD_MIB = 400.0
SAMPLE_SYMBOLS = 12

MARKETS = {
    "up": {
        "title": "업비트",
        "state": "scheduled-actions/📈-업비트-모의투자-분석/state",
        "live": "upbit_1m.db",
        "part_prefix": "upbit_1m_hist_pre",
        "manifest": "up_history_manifest.json",
        "manifest_parts_key": "parts",
        "key_col": "market",
        "ts_col": "ts_utc",
        "ts_kind": "text",
        "tz": "Asia/Seoul",
        "tz_label": "KST",
        "keep_days": 3,
        "journal": "wal",
        "extra_tables": ["fetch_log", "collect_runs", "market_visit"],
    },
    "kr": {
        "title": "한국주식",
        "state": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state",
        "live": "kr_1m.db",
        "part_prefix": "kr_1m_hist_",
        "manifest": "kr_history_manifest.json",
        "manifest_parts_key": "parts",
        "key_col": "symbol",
        "ts_col": "ts_utc",
        "ts_kind": "int",
        "tz": "Asia/Seoul",
        "tz_label": "KST",
        "keep_days": 3,
        "journal": "delete",
        "extra_tables": ["fetch_log"],
    },
    "us": {
        "title": "미국주식",
        "state": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state",
        "live": "us_1m.db",
        "part_prefix": "us_1m_hist_pre",
        "manifest": "us_history_manifest.json",
        "manifest_parts_key": "history_files",
        "key_col": "symbol",
        "ts_col": "ts_utc",
        "ts_kind": "int",
        "tz": "America/New_York",
        "tz_label": "ET",
        "keep_days": 3,
        "journal": "delete",
        "extra_tables": ["fetch_log", "partial_minutes"],
    },
}


# ---------------------------------------------------------------- helpers
def now_kst() -> str:
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def log(msg, **kw):
    obj = {"t": now_kst(), "msg": msg, **kw}
    print(json.dumps(obj, ensure_ascii=False), flush=True)


class Fail(Exception):
    pass


def ro(path, timeout=60):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=timeout)
    c.execute("PRAGMA busy_timeout=%d" % (timeout * 1000))
    c.execute("PRAGMA query_only=ON")
    c.execute("PRAGMA temp_store=FILE")
    return c


def q1(con, sql, args=()):
    r = con.execute(sql, args).fetchone()
    return r[0] if r else None


def sha_file(path, chunk=1 << 22):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(chunk), b""):
            h.update(b)
    return h.hexdigest()


def size_mib(p):
    return round(os.path.getsize(p) / 1048576, 2)


class Market:
    def __init__(self, code, base=ROOT):
        c = MARKETS[code]
        self.code = code
        self.cfg = c
        self.base = Path(base)
        self.state = self.base / c["state"]
        self.live = self.state / c["live"]
        self.arch = self.state / "archive"
        self.work = self.state / ".dbrotate"
        self.lock = self.work / "rotate.lock"
        self.st = self.work / "state.json"
        self.manifest = self.arch / c["manifest"]
        self.tz = ZoneInfo(c["tz"])
        self._daycache = {}
        self.hb = self.state / "check_heartbeat.log"
        self.meta = self.base / c["state"].split("/")[0] / c["state"].split("/")[1] / "meta.json"
        self.work.mkdir(parents=True, exist_ok=True)

    # -- timestamps
    def to_utc(self, v):
        """DB 의 ts 값을 UTC epoch 초로. (UP 처럼 한 DB 안에 TEXT ts 와 INTEGER bar_ts 가 섞여도 된다)"""
        if isinstance(v, (int, float)):
            return int(v)
        s = str(v).strip()
        if s.isdigit():          # 숫자 문자열(예: bar_ts INTEGER 가 TEXT 로 읽힌 경우)
            return int(s)
        s = s.replace("Z", "")
        if len(s) == 16:
            s += ":00"
        return int(datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp())

    def cutoff_value(self, day_utc_epoch):
        """일자 시작(UTC epoch)을 DB ts 형식으로."""
        if self.cfg["ts_kind"] == "int":
            return int(day_utc_epoch)
        return datetime.fromtimestamp(day_utc_epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

    def day_key(self, v):
        t = self.to_utc(v)
        c = self._daycache.get(t)
        if c is None:
            c = self._daycache[t] = datetime.fromtimestamp(t, self.tz).strftime("%Y-%m-%d")
        return c

    def day_start_utc(self, day_str):
        d = datetime.strptime(day_str, "%Y-%m-%d").replace(tzinfo=self.tz)
        return int(d.timestamp())

    # -- schema introspection
    def schema(self, con):
        rows = con.execute(
            "select type, name, tbl_name, sql from sqlite_master "
            "where sql is not null and name not like 'sqlite_%' order by type, name").fetchall()
        return [tuple(r) for r in rows]

    def tables(self, con):
        return [r[0] for r in con.execute(
            "select name from sqlite_master where type='table' and name not like 'sqlite_%' order by name")]

    def columns(self, con, table):
        return [r[1] for r in con.execute("pragma table_info(%s)" % table)]

    def key_cols(self, table):
        if table == "candles_1m":
            return [self.cfg["key_col"], self.cfg["ts_col"]]
        if table == "bar_receipts":
            return [self.cfg["key_col"], "bar_ts"]
        return None

    def receipt_matches(self, table):
        return table == "bar_receipts"

    # -- lock
    def acquire_lock(self):
        import fcntl
        self.fh = open(self.lock, "w")
        try:
            fcntl.flock(self.fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            if e.errno in (errno.EACCES, errno.EAGAIN):
                raise Fail("다른 분할 작업이 진행 중(lock busy)")
            raise
        self.fh.write(str(os.getpid()))
        self.fh.flush()

    def release_lock(self):
        try:
            import fcntl
            fcntl.flock(self.fh, fcntl.LOCK_UN)
            self.fh.close()
        except Exception:
            pass

    # -- collector idle
    def idle(self, need_s: int = 60):
        """다음 예약 회차까지 need_s 이상 여유 + 마지막 회차 종료 후 5초 이상."""
        now = time.time()
        nxt = None
        try:
            m = json.loads(self.meta.read_text(encoding="utf-8"))
            ra = m.get("next_run_at")
            if ra:
                nxt = datetime.fromisoformat(ra.replace("Z", "+00:00")).timestamp()
        except Exception:
            m = {}
        age = None
        try:
            lines = self.hb.read_text(encoding="utf-8", errors="replace").strip().splitlines()
            for ln in reversed(lines[-30:]):
                parts = ln.split("\t")
                if len(parts) >= 2:
                    age = now - datetime.strptime(parts[0].strip(), "%Y-%m-%d %H:%M:%S KST").replace(
                        tzinfo=KST).timestamp()
                    break
            gap_s = 300.0
            tm = []
            for ln in lines[-40:]:
                p = ln.split("\t")
                if len(p) >= 2:
                    try:
                        tm.append(datetime.strptime(p[0].strip(), "%Y-%m-%d %H:%M:%S KST").replace(
                            tzinfo=KST).timestamp())
                    except ValueError:
                        pass
            if len(tm) >= 3:
                gaps = sorted(b - a for a, b in zip(tm, tm[1:]) if 0 < b - a < 3600)
                if gaps:
                    gap_s = gaps[len(gaps) // 2]
        except Exception:
            gap_s = 300.0
        side = self.blocking_sidecars()
        ok = (age is not None and age >= 5 and (nxt is None or nxt - now >= need_s) and not side)
        return {"ok": bool(ok), "now": now, "next_run_in": (round(nxt - now, 1) if nxt else None),
                "hb_age": (round(age, 1) if age is not None else None),
                "interval_s": round(gap_s, 1), "sidecars": side,
                "next_run_at": m.get("next_run_at")}

    def wait_idle(self, max_wait=240, need_s=60):
        t0 = time.time()
        while time.time() - t0 < max_wait:
            info = self.idle(need_s)
            if info["ok"]:
                return info
            time.sleep(min(20, max_wait - (time.time() - t0)))
        raise Fail("수집기 유휴 창을 %.0f초 안에 못 잡음: %s" % (max_wait, self.idle(need_s)))

    def sidecars(self):
        out = []
        now = time.time()
        for suf in ("-journal", "-wal", "-shm"):
            p = Path(str(self.live) + suf)
            if p.exists():
                st = p.stat()
                if suf == "-shm" and st.st_size <= 32768 * 4:
                    continue
                if suf == "-wal" and st.st_size == 0:   # 체크포인트 완료된 빈 WAL 은 차단 사유가 아니다
                    out.append({"file": p.name, "bytes": 0, "stale": True})
                    continue
                # 60초 넘게 안 바뀐 롤백 저널은 고아(다음 open 때 자동 롤백) — 차단 사유가 아니다.
                if suf == "-journal" and (now - st.st_mtime) > 60:
                    out.append({"file": p.name, "bytes": st.st_size, "stale": True})
                    continue
                out.append({"file": p.name, "bytes": st.st_size})
        return out

    def blocking_sidecars(self):
        return [s for s in self.sidecars() if not s.get("stale")]

    def checkpoint(self):
        if not self.live.exists():
            return None
        try:
            c = sqlite3.connect(str(self.live), timeout=15)
            c.execute("PRAGMA busy_timeout=15000")
            r = c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            c.close()
            return r
        except Exception as e:
            return {"error": str(e)}


# ---------------------------------------------------------------- plan
def plan(m: Market, keep_days=None):
    cfg = m.cfg
    keep_days = int(keep_days or cfg["keep_days"])
    con = ro(m.live)
    try:
        days = []
        for (v,) in con.execute("select distinct %s from candles_1m" % cfg["ts_col"]):
            days.append(m.day_key(v))
        days = sorted(set(days))
        per = {}
        for (v, n) in con.execute("select %s, count(*) from candles_1m group by 1" % cfg["ts_col"]):
            k = m.day_key(v)
            per[k] = per.get(k, 0) + n
        rows = q1(con, "select count(*) from candles_1m")
        receipts = q1(con, "select count(*) from bar_receipts")
        extra = {t: q1(con, "select count(*) from %s" % t) for t in cfg["extra_tables"] if t in m.tables(con)}
        mx = q1(con, "select max(%s) from candles_1m" % cfg["ts_col"])
    finally:
        con.close()
    keep = days[-keep_days:] if days else []
    drop = days[:-keep_days] if days else []
    size = os.path.getsize(m.live)
    keep_rows = sum(per.get(d, 0) for d in keep)
    drop_rows = sum(per.get(d, 0) for d in drop)
    cut_day = keep[0] if keep else None
    return {
        "market": m.code, "live": str(m.live), "bytes": size, "mib": round(size / 1048576, 2),
        "rows": rows, "receipts": receipts, "extra": extra, "max_ts_day": (m.day_key(mx) if mx else None),
        "days": days, "keep_days": keep, "drop_days": drop, "cutoff_day": cut_day,
        "cutoff": (m.cutoff_value(m.day_start_utc(cut_day)) if cut_day else None),
        "keep_rows": keep_rows, "drop_rows": drop_rows,
        "est_live_mib": round(keep_rows / max(1, rows) * size / 1048576, 1),
        "mib_until_cap": round(LIMIT_MIB - size / 1048576, 2),
    }


# ---------------------------------------------------------------- snapshot
def phase_snapshot(m: Market):
    st = load_state(m)
    p = plan(m, st.get("keep_days"))
    stamp = st["stamp"]
    snap = m.work / ("snapshot_%s.db" % stamp)
    if snap.exists():
        snap.unlink()
    md5_before = (os.path.getsize(m.live), os.path.getmtime(m.live))
    src = sqlite3.connect(f"file:{m.live}?mode=ro", uri=True, timeout=60)
    src.execute("PRAGMA busy_timeout=60000")
    dst = sqlite3.connect(str(snap))
    src.backup(dst, pages=4096)
    dst.close()
    src.close()
    md5_after = (os.path.getsize(m.live), os.path.getmtime(m.live))
    snap_rows = q1(ro(snap), "select count(*) from candles_1m")
    snap_receipts = q1(ro(snap), "select count(*) from bar_receipts")
    st.update(snapshot=str(snap), snapshot_bytes=os.path.getsize(snap),
              snapshot_rows=snap_rows, snapshot_receipts=snap_receipts,
              live_untouched=(md5_before == md5_after), plan=p, phase="snapshot")
    save_state(m, st)
    log("snapshot", file=snap.name, mib=size_mib(snap), rows=snap_rows, receipts=snap_receipts,
        live_untouched=st["live_untouched"])
    if not st["live_untouched"]:
        log("WARN 원본 mtime/size 변동 — 수집기가 쓰는 중이었을 수 있음(스냅숏 자체는 일관)")
    return st


# ---------------------------------------------------------------- build
def phase_build(m: Market):
    st = load_state(m)
    snap = Path(st["snapshot"])
    assert snap.exists(), "snapshot missing"
    cut_day = st["plan"]["cutoff_day"]
    if not st["plan"].get("drop_days"):
        raise Fail("아카이브로 넘길 일자가 없음 — 분할하지 않는다")
    cutoff = m.cutoff_value(m.day_start_utc(cut_day))
    stamp = st["stamp"]
    cfg = m.cfg

    src = ro(snap)
    ddl_all = m.schema(src)
    tables = m.tables(src)
    tinfo = {t: m.columns(src, t) for t in tables}
    # 인덱스는 삽입 뒤에 만든다(속도). 테이블·뷰·트리거만 먼저.
    ddl_tables = [sql for (ty, name, tbl, sql) in ddl_all if ty == "table"]
    ddl_indexes = [sql for (ty, name, tbl, sql) in ddl_all if ty == "index"]
    page_size = q1(src, "PRAGMA page_size")
    user_ver = q1(src, "PRAGMA user_version")
    app_id = q1(src, "PRAGMA application_id")
    wal = q1(src, "PRAGMA journal_mode") == "wal"

    part_name = "%s%s_%s.db" % (cfg["part_prefix"], cut_day.replace("-", ""),
                                datetime.now(KST).strftime("%Y%m%dT%H%M%S"))
    part = m.arch / part_name
    new_live = m.work / ("newlive_%s.db" % stamp)
    for p in (part, new_live):
        if p.exists():
            p.unlink()

    def open_new(path):
        c = sqlite3.connect(str(path))
        c.execute("PRAGMA page_size=%d" % page_size)
        c.execute("PRAGMA journal_mode=OFF")
        c.execute("PRAGMA synchronous=OFF")
        c.execute("PRAGMA cache_size=-65536")
        c.execute("PRAGMA temp_store=MEMORY")
        for s in ddl_tables:
            c.execute(s)
        if user_ver:
            c.execute("PRAGMA user_version=%d" % user_ver)
        if app_id:
            c.execute("PRAGMA application_id=%d" % app_id)
        c.commit()
        return c

    P, L = open_new(part), open_new(new_live)
    key_col = cfg["key_col"]
    ts_col = cfg["ts_col"]
    cols = tinfo["candles_1m"]
    sel_idx = {c: i for i, c in enumerate(cols)}
    ts_i, key_i = sel_idx[ts_col], sel_idx[key_col]
    icols = ",".join("?" * len(cols))
    sql_c = "insert or replace into candles_1m values (%s)" % icols
    rcols = tinfo["bar_receipts"]
    rts_i = rcols.index("bar_ts")
    sql_r = "insert or replace into bar_receipts values (%s)" % ",".join("?" * len(rcols))
    batch = 50_000
    n = 0
    t0 = time.time()
    cur = src.execute("select %s from candles_1m order by rowid" % ",".join(cols))
    while True:
        rows = cur.fetchmany(batch)
        if not rows:
            break
        po, lo = [], []
        for r in rows:
            (po if m.to_utc(r[ts_i]) < m.to_utc(cutoff) else lo).append(r)
        if po:
            P.executemany(sql_c, po)
        if lo:
            L.executemany(sql_c, lo)
        n += len(rows)
        if n % 500_000 == 0:
            P.commit(); L.commit()
            log("build candles", rows=n, sec=round(time.time() - t0, 1))
    P.commit(); L.commit()
    # 수신기록
    nr = 0
    rcur = src.execute("select %s from bar_receipts order by rowid" % ",".join(rcols))
    while True:
        rows = rcur.fetchmany(batch)
        if not rows:
            break
        po, lo = [], []
        for r in rows:
            (po if m.to_utc(r[rts_i]) < m.to_utc(cutoff) else lo).append(r)
        if po:
            P.executemany(sql_r, po)
        if lo:
            L.executemany(sql_r, lo)
        nr += len(rows)
    P.commit(); L.commit()
    # 작은 부가 테이블은 양쪽에 전부 복제(이력 파트 관례: fetch_log 동봉)
    for t in cfg["extra_tables"]:
        if t not in tables:
            continue
        tc = tinfo[t]
        rows = src.execute("select %s from %s" % (",".join(tc), t)).fetchall()
        sqlx = "insert or replace into %s values (%s)" % (t, ",".join("?" * len(tc)))
        if rows:
            P.executemany(sqlx, rows)
            L.executemany(sqlx, rows)
        P.commit(); L.commit()
    # 인덱스 생성
    for s in ddl_indexes:
        try:
            P.execute(s); L.execute(s)
        except sqlite3.OperationalError as e:
            if "already exists" not in str(e):
                raise
    P.commit(); L.commit()
    L.execute("PRAGMA journal_mode=%s" % ("WAL" if wal else "DELETE")).fetchone()
    L.commit()
    P.close(); L.close(); src.close()

    st.update(part=str(part), new_live=str(new_live), cutoff=cutoff, cutoff_day=cut_day,
              build_rows=n, build_receipts=nr, build_s=round(time.time() - t0, 1),
              journal_mode=("wal" if wal else "delete"), phase="build")
    save_state(m, st)
    log("build done", part=part.name, part_mib=size_mib(part), new_mib=size_mib(new_live),
        rows=n, receipts=nr, sec=st["build_s"])
    return st


# ---------------------------------------------------------------- hashes
def day_hashes(path, m: Market):
    """일자별 (행수, 지문) — 봉과 영수증 모두. 순서는 key,ts 로 고정."""
    cfg = m.cfg
    out = {"candles": {}, "receipts": {}}
    con = ro(path)
    cols = m.columns(con, "candles_1m")
    ts_i = cols.index(cfg["ts_col"])
    sql = ("select %s from candles_1m order by %s, %s"
           % (",".join(cols), cfg["key_col"], cfg["ts_col"]))
    t0 = time.time()
    day_key = m.day_key
    cur = con.execute(sql)
    cur_h = {}
    while True:
        rows = cur.fetchmany(100_000)
        if not rows:
            break
        for r in rows:
            d = day_key(r[ts_i])
            e = cur_h.get(d)
            if e is None:
                e = cur_h[d] = [0, hashlib.sha256()]
            e[0] += 1
            e[1].update(("|".join(map(str, r)) + "\n").encode())
    out["candles"] = {d: {"rows": v[0], "sha": v[1].hexdigest()} for d, v in cur_h.items()}
    log("hash candles", file=Path(path).name, rows=sum(v[0] for v in cur_h.values()),
        sec=round(time.time() - t0, 1))
    if "bar_receipts" in m.tables(con):
        rcols = m.columns(con, "bar_receipts")
        r_h = {}
        rts = rcols.index("bar_ts")
        rcur = con.execute("select %s from bar_receipts order by %s, bar_ts"
                           % (",".join(rcols), cfg["key_col"]))
        while True:
            rows = rcur.fetchmany(100_000)
            if not rows:
                break
            for r in rows:
                d = day_key(r[rts])
                e = r_h.get(d)
                if e is None:
                    e = r_h[d] = [0, hashlib.sha256()]
                e[0] += 1
                e[1].update(("|".join(map(str, r)) + "\n").encode())
        out["receipts"] = {d: {"rows": v[0], "sha": v[1].hexdigest()} for d, v in r_h.items()}
    con.close()
    return out


def phase_verify(m: Market, do_key=True):
    """코어 검증(일자별 행수·지문·경계·무결성). 키 EXCEPT 는 별도 phase(시간 상한 분리)."""
    st = load_state(m)
    snap, part, new_live = Path(st["snapshot"]), Path(st["part"]), Path(st["new_live"])
    cut_day = st["cutoff_day"]
    t0 = time.time()
    hs = day_hashes(snap, m)
    hp = day_hashes(part, m)
    hl = day_hashes(new_live, m)
    checks = {}
    all_days = set(hs["candles"]) | set(hp["candles"]) | set(hl["candles"])
    dup_days = [d for d in all_days if d in hp["candles"] and d in hl["candles"]]
    union_rows = {d: hp["candles"].get(d, {}).get("rows", 0) + hl["candles"].get(d, {}).get("rows", 0)
                  for d in all_days}
    union_sha_ok = all(
        next((x["sha"] for x in (hp["candles"].get(d), hl["candles"].get(d)) if x), None)
        == hs["candles"][d]["sha"] for d in hs["candles"])
    checks["candles_days_equal"] = all(set(hs["candles"]) == set(hp["candles"]) | set(hl["candles"]) for _ in [0])
    checks["candles_rows_union_equal"] = all(union_rows[d] == hs["candles"][d]["rows"] for d in all_days)
    checks["candles_payload_sha_equal"] = union_sha_ok
    checks["candles_no_day_overlap"] = not dup_days
    rdays = set(hs["receipts"]) | set(hp["receipts"]) | set(hl["receipts"])
    r_union_rows = {d: hp["receipts"].get(d, {}).get("rows", 0) + hl["receipts"].get(d, {}).get("rows", 0)
                    for d in rdays}
    checks["receipts_rows_union_equal"] = all(
        r_union_rows[d] == hs["receipts"].get(d, {}).get("rows", 0) for d in rdays)
    checks["receipts_sha_equal"] = all(
        next((x["sha"] for x in (hp["receipts"].get(d), hl["receipts"].get(d)) if x), None)
        == hs["receipts"][d]["sha"] for d in hs["receipts"])
    checks["receipts_no_day_overlap"] = not [d for d in rdays if d in hp["receipts"] and d in hl["receipts"]]
    checks["boundary_days"] = {"live_days": sorted(hl["candles"]), "part_days": sorted(hp["candles"]),
                               "cutoff_day": cut_day}
    checks["boundary_no_overlap"] = (not hl["candles"]) or (not hp["candles"]) or (
        max(hp["candles"]) < min(hl["candles"]))
    checks["live_min_day"] = min(hl["candles"]) if hl["candles"] else None

    # ---- 독립 대조: 키 EXCEPT (스냅숏 vs part∪live) — 300초 셸 상한 때문에 별도 phase 로 뺀다
    t1 = time.time()
    key_check = {"done": False}
    if not do_key:
        key_check = {"done": False, "pending": True}
    try:
        if not do_key:
            raise StopIteration
        c = sqlite3.connect(str(new_live), timeout=60)
        c.execute("PRAGMA busy_timeout=60000")
        c.execute("ATTACH DATABASE ? AS part", (f"file:{part}?mode=ro",))
        c.execute("ATTACH DATABASE ? AS snap", (f"file:{snap}?mode=ro",))
        kc, ts = m.cfg["key_col"], m.cfg["ts_col"]
        n_snap = c.execute("select count(*) from snap.candles_1m").fetchone()[0]
        n_union = c.execute(
            "select count(*) from (select %s,%s from main.candles_1m union all "
            "select %s,%s from part.candles_1m)" % (kc, ts, kc, ts)).fetchone()[0]
        n_distinct = c.execute(
            "select count(*) from (select %s,%s from main.candles_1m union "
            "select %s,%s from part.candles_1m)" % (kc, ts, kc, ts)).fetchone()[0]
        only_snap = c.execute(
            "select count(*) from (select %s,%s from snap.candles_1m except "
            "select %s,%s from main.candles_1m except select %s,%s from part.candles_1m)"
            % (kc, ts, kc, ts, kc, ts)).fetchone()[0]
        only_out = c.execute(
            "select count(*) from (select %s,%s from main.candles_1m except select %s,%s from snap.candles_1m)"
            % (kc, ts, kc, ts)).fetchone()[0] + c.execute(
            "select count(*) from (select %s,%s from part.candles_1m except select %s,%s from snap.candles_1m)"
            % (kc, ts, kc, ts)).fetchone()[0]
        rs_only_snap = c.execute(
            "select count(*) from (select %s,bar_ts from snap.bar_receipts except "
            "select %s,bar_ts from main.bar_receipts except select %s,bar_ts from part.bar_receipts)"
            % (kc, kc, kc)).fetchone()[0]
        rs_only_out = c.execute(
            "select count(*) from (select %s,bar_ts from main.bar_receipts except "
            "select %s,bar_ts from snap.bar_receipts)" % (kc, kc)).fetchone()[0] + c.execute(
            "select count(*) from (select %s,bar_ts from part.bar_receipts except "
            "select %s,bar_ts from snap.bar_receipts)" % (kc, kc)).fetchone()[0]
        key_check = {"done": True, "snap_rows": n_snap, "union_all": n_union,
                     "union_distinct": n_distinct, "duplicate_keys": n_union - n_distinct,
                     "keys_missing_from_output": only_snap, "keys_extra_in_output": only_out,
                     "receipt_keys_missing": rs_only_snap, "receipt_keys_extra": rs_only_out,
                     "sec": round(time.time() - t1, 1)}
        c.close()
    except StopIteration:
        pass
    except Exception as e:
        key_check = {"done": False, "error": str(e), "sec": round(time.time() - t1, 1)}
    checks["key_union"] = key_check
    if key_check.get("done"):
        checks["key_union_ok"] = (key_check["keys_missing_from_output"] == 0
                                  and key_check["keys_extra_in_output"] == 0
                                  and key_check["duplicate_keys"] == 0
                                  and key_check["receipt_keys_missing"] == 0
                                  and key_check["receipt_keys_extra"] == 0)
    else:
        checks["key_union_ok"] = False

    # ---- 무결성·스키마
    def integrity(p):
        c = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
        r = [x[0] for x in c.execute("PRAGMA integrity_check")]
        c.close()
        return r

    checks["integrity_live"] = integrity(new_live)
    checks["integrity_part"] = integrity(part)
    snap_schema = m.schema(ro(snap))
    live_schema = m.schema(ro(new_live))
    part_schema = m.schema(ro(part))
    checks["schema_tables_equal"] = ([s for s in snap_schema if s[0] == "table"]
                                     == [s for s in live_schema if s[0] == "table"])
    checks["indexes_equal"] = (sorted(s[1] for s in snap_schema if s[0] == "index")
                               == sorted(s[1] for s in live_schema if s[0] == "index"))
    checks["part_indexes_equal"] = (sorted(s[1] for s in snap_schema if s[0] == "index")
                                    == sorted(s[1] for s in part_schema if s[0] == "index"))
    c = ro(new_live)
    checks["extra_tables_equal"] = {}
    for t in m.cfg["extra_tables"]:
        a = q1(ro(snap), "select count(*) from %s" % t) if t in m.tables(ro(snap)) else None
        b = q1(c, "select count(*) from %s" % t) if t in m.tables(c) else None
        checks["extra_tables_equal"][t] = {"snapshot": a, "live": b, "equal": a == b}
    c.close()
    checks["live_rows"] = q1(ro(new_live), "select count(*) from candles_1m")
    checks["live_receipts"] = q1(ro(new_live), "select count(*) from bar_receipts")
    checks["part_rows"] = q1(ro(part), "select count(*) from candles_1m")
    checks["part_receipts"] = q1(ro(part), "select count(*) from bar_receipts")
    checks["live_bytes"] = os.path.getsize(new_live)
    checks["live_under_cap"] = checks["live_bytes"] <= LIMIT_MIB * 1048576
    checks["part_bytes"] = os.path.getsize(part)
    checks["part_under_cap"] = checks["part_bytes"] <= LIMIT_MIB * 1048576
    checks["sum_rows_equal"] = (checks["live_rows"] + checks["part_rows"]
                                == st["snapshot_rows"])
    checks["sum_receipts_equal"] = (checks["live_receipts"] + checks["part_receipts"]
                                    == st["snapshot_receipts"])
    checks["fetch_log_live_equal"] = checks["extra_tables_equal"].get("fetch_log", {}).get("equal", True)

    core_ok = all([
        checks["candles_rows_union_equal"], checks["candles_payload_sha_equal"],
        checks["candles_no_day_overlap"], checks["receipts_rows_union_equal"],
        checks["receipts_sha_equal"], checks["receipts_no_day_overlap"],
        checks["boundary_no_overlap"],
        checks["integrity_live"] == ["ok"], checks["integrity_part"] == ["ok"],
        checks["schema_tables_equal"], checks["indexes_equal"], checks["part_indexes_equal"],
        checks["live_under_cap"], checks["part_under_cap"], checks["sum_rows_equal"],
        checks["sum_receipts_equal"], checks["fetch_log_live_equal"],
    ])
    checks["core_pass"] = bool(core_ok)
    checks["all_pass"] = bool(core_ok and checks["key_union_ok"])
    st.update(checks=checks, verify_s=round(time.time() - t0, 1), phase="verify")
    save_state(m, st)
    log("verify", all_pass=checks["all_pass"], core_pass=core_ok, key_pending=not do_key,
        live_mib=size_mib(new_live), part_mib=size_mib(part),
        live_rows=checks["live_rows"], part_rows=checks["part_rows"], sec=st["verify_s"])
    if not checks["all_pass"]:
        bad = {k: v for k, v in checks.items() if v is False}
        log("VERIFY FAIL", failed=list(bad))
    return st


def phase_verifykey(m: Market):
    """키 EXCEPT 단독 실행 — 코어 검증이 통과한 상태에서만 의미가 있다."""
    st = load_state(m)
    ch = st.get("checks") or {}
    if not ch.get("core_pass"):
        raise Fail("core verify 미통과 — key 검증 불필요/불가")
    snap, part, new_live = Path(st["snapshot"]), Path(st["part"]), Path(st["new_live"])
    t1 = time.time()
    kc, ts = m.cfg["key_col"], m.cfg["ts_col"]
    c = sqlite3.connect(str(new_live), timeout=60)
    c.execute("PRAGMA busy_timeout=60000")
    c.execute("ATTACH DATABASE ? AS part", (f"file:{part}?mode=ro",))
    c.execute("ATTACH DATABASE ? AS snap", (f"file:{snap}?mode=ro",))
    n_snap = c.execute("select count(*) from snap.candles_1m").fetchone()[0]
    n_union = c.execute(
        "select count(*) from (select %s,%s from main.candles_1m union all "
        "select %s,%s from part.candles_1m)" % (kc, ts, kc, ts)).fetchone()[0]
    n_distinct = c.execute(
        "select count(*) from (select %s,%s from main.candles_1m union "
        "select %s,%s from part.candles_1m)" % (kc, ts, kc, ts)).fetchone()[0]
    only_snap = c.execute(
        "select count(*) from (select %s,%s from snap.candles_1m except "
        "select %s,%s from main.candles_1m except select %s,%s from part.candles_1m)"
        % (kc, ts, kc, ts, kc, ts)).fetchone()[0]
    only_out = c.execute(
        "select count(*) from (select %s,%s from main.candles_1m except select %s,%s from snap.candles_1m)"
        % (kc, ts, kc, ts)).fetchone()[0] + c.execute(
        "select count(*) from (select %s,%s from part.candles_1m except select %s,%s from snap.candles_1m)"
        % (kc, ts, kc, ts)).fetchone()[0]
    rs_only_snap = c.execute(
        "select count(*) from (select %s,bar_ts from snap.bar_receipts except "
        "select %s,bar_ts from main.bar_receipts except select %s,bar_ts from part.bar_receipts)"
        % (kc, kc, kc)).fetchone()[0]
    rs_only_out = c.execute(
        "select count(*) from (select %s,bar_ts from main.bar_receipts except "
        "select %s,bar_ts from snap.bar_receipts)" % (kc, kc)).fetchone()[0] + c.execute(
        "select count(*) from (select %s,bar_ts from part.bar_receipts except "
        "select %s,bar_ts from snap.bar_receipts)" % (kc, kc)).fetchone()[0]
    c.close()
    key = {"done": True, "snap_rows": n_snap, "union_all": n_union,
           "union_distinct": n_distinct, "duplicate_keys": n_union - n_distinct,
           "keys_missing_from_output": only_snap, "keys_extra_in_output": only_out,
           "receipt_keys_missing": rs_only_snap, "receipt_keys_extra": rs_only_out,
           "sec": round(time.time() - t1, 1)}
    key_ok = (key["keys_missing_from_output"] == 0 and key["keys_extra_in_output"] == 0
              and key["duplicate_keys"] == 0 and key["receipt_keys_missing"] == 0
              and key["receipt_keys_extra"] == 0)
    ch["key_union"] = key
    ch["key_union_ok"] = bool(key_ok)
    ch["all_pass"] = bool(ch.get("core_pass") and key_ok)
    st["checks"] = ch
    st["phase"] = "verifykey"
    save_state(m, st)
    log("verify-key", key_ok=key_ok, all_pass=ch["all_pass"], **{k: key[k] for k in
        ("snap_rows", "duplicate_keys", "keys_missing_from_output", "keys_extra_in_output",
         "receipt_keys_missing", "receipt_keys_extra", "sec")})
    return st


# ---------------------------------------------------------------- swap
def phase_swap(m: Market, apply=True):
    st = load_state(m)
    if not st.get("checks", {}).get("all_pass"):
        raise Fail("verify 미통과 — 교체 금지")
    new_live, part = Path(st["new_live"]), Path(st["part"])
    if not apply:
        log("dry-run: swap 생략", new_live=str(new_live))
        return st

    # 1) 원본 바이트 보존(교체 직전 상태) — 지우지 않는다
    pre = m.arch / ("%s_precutover_%s.db" % (m.cfg["live"].replace(".db", ""),
                                             datetime.now(KST).strftime("%Y%m%dT%H%M%S")))
    m.wait_idle(240, need_s=60)
    ck = m.checkpoint()
    shutil.copy2(m.live, pre)
    ok_copy = (os.path.getsize(pre) == os.path.getsize(m.live))
    st["precutover"] = {"path": str(pre), "bytes": os.path.getsize(pre),
                        "sha256": sha_file(pre), "size_match": ok_copy, "checkpoint": ck}
    log("precutover", file=pre.name, mib=size_mib(pre), size_match=ok_copy)
    if not ok_copy:
        raise Fail("절체 전 사본 크기 불일치 — swap 중단")

    # 2) 쓰기 잠금 → 스냅숏 이후 유입분 병합 → 원자 교체 → 커밋
    info = m.wait_idle(240, need_s=60)
    con = sqlite3.connect(str(m.live), timeout=20)
    con.execute("PRAGMA busy_timeout=20000")
    con.execute("BEGIN IMMEDIATE")
    try:
        cols = m.columns(con, "candles_1m")
        rcols = m.columns(con, "bar_receipts")
        wm = st.get("watermark") or {}
        # 워터마크: 스냅숏 시점의 rowid 최대값(스냅숏 파일에서 읽음)
        snapc = ro(st["snapshot"])
        snap_max_rowid = q1(snapc, "select max(rowid) from candles_1m")
        snap_max_rrowid = q1(snapc, "select max(rowid) from bar_receipts")
        snap_cut_ts = st["cutoff"]
        # 라이브는 교체 전 원본과 같으므로 rowid 비교가 성립한다(수집기는 INSERT OR IGNORE).
        new = sqlite3.connect(str(new_live))
        new.execute("PRAGMA busy_timeout=20000")
        cur = con.execute("select %s from candles_1m where rowid > ?" % ",".join(cols),
                          (snap_max_rowid or 0,))
        ins = 0
        while True:
            rows = cur.fetchmany(20000)
            if not rows:
                break
            new.executemany("insert or replace into candles_1m values (%s)"
                            % ",".join("?" * len(cols)), rows)
            ins += len(rows)
        rcur = con.execute("select %s from bar_receipts where rowid > ?" % ",".join(rcols),
                           (snap_max_rrowid or 0,))
        rins = 0
        while True:
            rows = rcur.fetchmany(20000)
            if not rows:
                break
            new.executemany("insert or replace into bar_receipts values (%s)"
                            % ",".join("?" * len(rcols)), rows)
            rins += len(rows)
        # 부가 테이블 최신값 동기화(작다)
        for t in m.cfg["extra_tables"]:
            try:
                tc = m.columns(new, t)
                rows = con.execute("select %s from %s" % (",".join(tc), t)).fetchall()
                new.executemany("insert or replace into %s values (%s)" % (t, ",".join("?" * len(tc))),
                                rows)
            except sqlite3.Error:
                pass
        new.commit()
        # 교체 전 최종 확인: 새 라이브가 상한 이하이고 최소 시각이 cutoff 이상
        nb = os.path.getsize(new_live)
        if nb > LIMIT_MIB * 1048576:
            new.close(); con.execute("ROLLBACK"); con.close()
            raise Fail("새 라이브가 상한 초과: %.2fMiB" % (nb / 1048576))
        new.close()
        # WAL 시장: 체크포인트 후 사이드카 제거(교체 후 옛 -wal 이 붙으면 손상)
        for suf in ("-wal", "-shm"):
            p = Path(str(m.live) + suf)
            if p.exists():
                try:
                    p.unlink()
                except OSError:
                    pass
        mtime_old = os.path.getmtime(m.live)
        os.replace(str(new_live), str(m.live))
        con.execute("COMMIT")
        st["swap"] = {"inflow_candles": ins, "inflow_receipts": rins,
                      "live_bytes_before": os.path.getsize(pre), "live_bytes_after": nb,
                      "at": now_kst(), "idle": info}
        log("swapped", inflow_candles=ins, inflow_receipts=rins,
            live_mib=round(nb / 1048576, 2))
    except Exception:
        try:
            con.execute("ROLLBACK")
        except Exception:
            pass
        raise
    finally:
        con.close()

    # 3) fresh read — 교체 결과 확인
    c = ro(m.live)
    live_rows = q1(c, "select count(*) from candles_1m")
    live_min = q1(c, "select min(%s) from candles_1m" % m.cfg["ts_col"])
    live_max = q1(c, "select max(%s) from candles_1m" % m.cfg["ts_col"])
    integ = [r[0] for r in c.execute("PRAGMA integrity_check")]
    c.close()
    st["post_swap"] = {"live_rows": live_rows, "live_min_day": (m.day_key(live_min) if live_min else None),
                       "live_max_day": (m.day_key(live_max) if live_max else None),
                       "integrity": integ, "mib": size_mib(m.live)}
    st["phase"] = "swap"
    save_state(m, st)
    log("post-swap read", **{k: st["post_swap"][k] for k in ("live_rows", "live_min_day", "integrity", "mib")})
    if integ != ["ok"] or live_rows < st["checks"]["live_rows"]:
        log("POST CHECK FAIL — rollback")
        rollback(m, st, "post-check failed")
        raise Fail("post check 실패 → rollback 완료")
    return st


def rollback(m: Market, st, reason):
    pre = Path(st["precutover"]["path"])
    if not pre.exists():
        raise Fail("rollback 불가: 절체 전 사본 없음")
    for suf in ("-wal", "-shm"):
        p = Path(str(m.live) + suf)
        if p.exists():
            p.unlink()
    os.replace(str(pre), str(m.live))
    st["rollback"] = {"at": now_kst(), "reason": reason, "restored_from": str(pre)}
    st["phase"] = "rolled_back"
    save_state(m, st)
    log("ROLLBACK", reason=reason, restored=str(pre))


# ---------------------------------------------------------------- manifest + post
def update_manifest(m: Market, st):
    man = {}
    if m.manifest.exists():
        try:
            man = json.loads(m.manifest.read_text(encoding="utf-8"))
        except ValueError:
            man = {}
        bak = m.arch / ("%s_%s.json" % (m.manifest.stem, datetime.now(KST).strftime("%Y%m%dT%H%M%S")))
        shutil.copy2(m.manifest, bak)
    part = Path(st["part"])
    key = m.cfg["manifest_parts_key"]
    if key == "history_files":
        # US: 절대경로 목록, 새 파트를 맨 앞(=최신 우선)
        lst = [str(part)] + [p for p in man.get(key, []) if Path(p).name != part.name]
        man[key] = lst
        man["live"] = str(m.live)
        man.setdefault("kind", "us_history_manifest")
        man["live_rows"] = st["checks"]["live_rows"]
        man["updated_at"] = now_kst()
        cut = st.get("cutovers") or man.get("cutovers") or []
    else:
        lst = [part.name] + [Path(p).name for p in man.get(key, []) if Path(p).name != part.name]
        lst = [p for p in lst if (m.arch / Path(p).name).exists()]
        man[key] = lst
        man["live"] = m.cfg["live"]
        man["version"] = int(man.get("version") or 1) + 1
        man["updated_at_kst"] = now_kst()
        man["cutover_at_kst"] = j = now_kst()
        cut = man.get("history") or []
        if man.get("kind") == "up_history_manifest":
            # p88 엔진이 쓰던 UP 매니페스트 형식(라이브/파트 합계)도 같이 최신화
            man["live"] = m.cfg["live"]
            man["live_rows"] = st["checks"]["live_rows"]
            man["parts_rows_sum"] = sum(
                q1(ro(m.arch / Path(p).name), "select count(*) from candles_1m")
                for p in lst if (m.arch / Path(p).name).exists())
            man["overlap_live_parts"] = 0
            cut = man.get("cutovers") or []
    entry = {"at_kst": now_kst(), "part": part.name, "cutoff": st["cutoff_day"],
             "cutoff_tz": m.cfg["tz_label"], "live_rows": st["checks"]["live_rows"],
             "part_rows": st["checks"]["part_rows"], "live_mib": size_mib(m.live),
             "part_mib": size_mib(part), "inflow_candles": st.get("swap", {}).get("inflow_candles"),
             "verified": "rows+payload_sha+receipts_sha+key_except"}
    cut.append(entry)
    man["history" if key == "parts" else "cutovers"] = cut[-40:]
    tmp = m.manifest.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(man, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, m.manifest)
    st["manifest"] = {"path": str(m.manifest), "parts": len(man[key]), "entry": entry}
    save_state(m, st)
    log("manifest updated", parts=len(man[key]), cutoff=st["cutoff_day"])
    return man


def sample_fingerprint(m: Market, con, view="candles_1m"):
    cfg = m.cfg
    kc, ts = cfg["key_col"], cfg["ts_col"]
    syms = [r[0] for r in con.execute("select distinct %s from %s order by 1 limit 400" % (kc, view))]
    if not syms:
        return {"symbols": 0, "rows": 0, "sha": None}
    step = max(1, len(syms) // SAMPLE_SYMBOLS)
    picked = syms[::step][:SAMPLE_SYMBOLS]
    cols = m.columns(con, view)
    h = hashlib.sha256()
    n = 0
    for s in picked:
        for r in con.execute("select %s from %s where %s=? order by %s"
                             % (",".join(cols), view, kc, ts), (s,)):
            h.update(("|".join(map(str, r)) + "\n").encode())
            n += 1
    return {"symbols": len(picked), "rows": n, "sha": h.hexdigest()}


def sample_pick(m: Market, con):
    kc = m.cfg["key_col"]
    syms = [r[0] for r in con.execute(
        "select distinct %s from candles_1m order by 1 limit 400" % kc)]
    if not syms:
        return []
    step = max(1, len(syms) // SAMPLE_SYMBOLS)
    return syms[::step][:SAMPLE_SYMBOLS]


def sample_union_hash(m: Market, live, parts, syms):
    """선택 종목들의 **전 이력**을 라이브+파트 합집합으로 지문화한다(라이브 우선 = 소비자 뷰 순서).
    인덱스(symbol, ts) 로 종목별 조회만 하므로 수백 행 × 12종목으로 싸다."""
    if not syms:
        return {"symbols": 0, "rows": 0, "sha": None}
    kc, ts = m.cfg["key_col"], m.cfg["ts_col"]
    con = ro(live)
    for i, p in enumerate(parts):
        con.execute("ATTACH DATABASE ? AS h%d" % i, (f"file:{p}?mode=ro",))
    cols = m.columns(con, "candles_1m")
    sel = ",".join(cols)
    tsi = cols.index(ts)
    h = hashlib.sha256()
    n = 0
    try:
        for s in syms:
            seen = {}
            for db in ["main"] + ["h%d" % i for i in range(len(parts))]:
                for r in con.execute("select %s from %s.candles_1m where %s=? "
                                     % (sel, db, kc), (s,)):
                    k = r[tsi]
                    if k not in seen:
                        seen[k] = r
            for k in sorted(seen, key=lambda x: str(x)):
                h.update(("|".join(map(str, seen[k])) + "\n").encode())
                n += 1
    finally:
        con.close()
    return {"symbols": len(syms), "rows": n, "sha": h.hexdigest()}


def phase_post(m: Market):
    """통합 조회(소비자 경로) 불변 확인 — 선택 종목 전 이력이 분할 전과 같은지."""
    st = load_state(m)
    if not st.get("swap"):
        raise Fail("post 는 교체(swap) 후에만 실행한다 — 매니페스트에 실제로 분리되지 않은 파트를 넣지 않는다")
    man = json.loads(m.manifest.read_text(encoding="utf-8"))
    key = m.cfg["manifest_parts_key"]
    parts = [Path(p) if key == "history_files" else (m.arch / Path(p).name) for p in man.get(key, [])]
    parts = [p for p in parts if p.exists()]
    t0 = time.time()
    syms = st.get("sample_symbols") or []
    after = sample_union_hash(m, m.live, parts, syms)
    before = st.get("sample_before") or {}
    same = (before.get("sha") == after.get("sha") and before.get("rows") == after.get("rows"))
    c = ro(m.live)
    live_rows = q1(c, "select count(*) from candles_1m")
    c.close()
    part_rows = sum(q1(ro(p), "select count(*) from candles_1m") for p in parts)
    out = {"at": now_kst(), "live_rows": live_rows, "parts": len(parts), "parts_rows_sum": part_rows,
           "sample_before": before, "sample_after": after, "union_sample_equal": same,
           "union_rows_floor": live_rows + st.get("checks", {}).get("part_rows", 0),
           "sec": round(time.time() - t0, 1)}
    st["post_union"] = out
    st["phase"] = "done"
    save_state(m, st)
    log("post union", live_rows=live_rows, parts=len(parts), parts_rows_sum=part_rows,
        union_sample_equal=same, sample_rows=after["rows"], sec=out["sec"])
    if not same:
        log("POST UNION MISMATCH", before=before, after=after)
        raise Fail("통합 조회 표본 불변 위반 — rollback 필요 검토")
    return st


# ---------------------------------------------------------------- state
def load_state(m: Market):
    if m.st.exists():
        return json.loads(m.st.read_text(encoding="utf-8"))
    raise Fail("state 없음 — preflight 부터 시작하세요")


def save_state(m: Market, st):
    tmp = m.st.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(st, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, m.st)
    if st.get("phase") in ("done", "rolled_back"):
        hist = m.work / "history"
        hist.mkdir(exist_ok=True)
        dst = hist / ("%s_%s_%s.json" % (m.code, st.get("stamp"), st.get("phase")))
        if not dst.exists():
            dst.write_text(json.dumps(st, ensure_ascii=False, indent=1), encoding="utf-8")


def archive_state(m: Market):
    """새 회차가 이전 회차의 증거(checks·swap·post_union)를 지우지 않게 먼저 보존한다."""
    if not m.st.exists():
        return
    try:
        old = json.loads(m.st.read_text(encoding="utf-8"))
    except ValueError:
        return
    if old.get("phase") in ("done", "rolled_back"):
        hist = m.work / "history"
        hist.mkdir(exist_ok=True)
        dst = hist / ("%s_%s_%s.json" % (m.code, old.get("stamp"), old.get("phase")))
        if not dst.exists():
            dst.write_text(json.dumps(old, ensure_ascii=False, indent=1), encoding="utf-8")


def new_state(m: Market, keep_days, threshold):
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    return {"market": m.code, "stamp": stamp, "keep_days": keep_days,
            "threshold_mib": threshold, "started_at": now_kst(), "phase": "init"}


def phase_preflight(m: Market, keep_days, threshold, force=False):
    archive_state(m)
    st = new_state(m, keep_days, threshold)
    if not m.live.exists():
        raise Fail("live DB 없음: %s" % m.live)
    mib = size_mib(m.live)
    p = plan(m, keep_days)
    st["plan"] = p
    st["size_mib"] = mib
    st["over_threshold"] = mib >= threshold
    c = ro(m.live)
    st["integrity_before"] = [r[0] for r in c.execute("PRAGMA quick_check")]
    st["live_rows_before"] = q1(c, "select count(*) from candles_1m")
    st["journal_mode_before"] = q1(c, "PRAGMA journal_mode")
    c.close()
    st["sidecars_before"] = m.sidecars()
    # 통합 조회 불변의 기준값 — 선택 종목 전 이력(라이브+기존 파트) 지문
    try:
        man = json.loads(m.manifest.read_text(encoding="utf-8")) if m.manifest.exists() else {}
        kk = m.cfg["manifest_parts_key"]
        pre_parts = [Path(p) if kk == "history_files" else (m.arch / Path(p).name)
                     for p in man.get(kk, [])]
        pre_parts = [p for p in pre_parts if p.exists()]
        c = ro(m.live)
        syms = sample_pick(m, c)
        c.close()
        st["sample_symbols"] = syms
        st["sample_before"] = sample_union_hash(m, m.live, pre_parts, syms)
    except Exception as e:
        st["sample_before"] = {"error": str(e)}
    st["phase"] = "preflight"
    save_state(m, st)
    log("preflight", market=m.code, mib=mib, threshold=threshold, over=p["mib"] >= threshold,
        rows=p["rows"], days=len(p["days"]), keep=p["keep_days"], drop=p["drop_days"],
        est_live_mib=p["est_live_mib"], integrity=st["integrity_before"][:3],
        journal=st["journal_mode_before"], sidecars=[s["file"] for s in st["sidecars_before"]])
    if not force and mib < threshold:
        log("임계치 미만 — 분할 불필요", note="--force 로 강제 가능")
    if not p["drop_days"]:
        log("아카이브로 넘길 일자가 없음 — 분할 생략", keep=p["keep_days"])
    return st


# ---------------------------------------------------------------- selftest
def selftest():
    """격리 합성 DB 로 6단계 전 구간 + 불일치 시 교체 금지까지 확인."""
    base = ROOT / "research" / "db_rotate_3m" / "selftest"
    if base.exists():
        shutil.rmtree(base)
    state = base / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
    (state / "archive").mkdir(parents=True)
    db = state / "kr_1m.db"
    c = sqlite3.connect(str(db))
    c.execute("""CREATE TABLE candles_1m (symbol TEXT NOT NULL, ts_utc INTEGER NOT NULL,
                 ts_kst TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
                 close REAL NOT NULL, volume REAL NOT NULL, PRIMARY KEY(symbol, ts_utc))""")
    c.execute("""CREATE TABLE bar_receipts (symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
                 received_at INTEGER NOT NULL, PRIMARY KEY(symbol, bar_ts))""")
    c.execute("""CREATE TABLE fetch_log (symbol TEXT PRIMARY KEY, name TEXT, market TEXT,
                 last_fetched_at TEXT, status TEXT NOT NULL, error_msg TEXT, candles_saved INTEGER DEFAULT 0)""")
    c.execute("CREATE INDEX ix_candles_1m_ts on candles_1m(ts_utc)")
    KSToff = 32400
    day0 = int(datetime(2026, 12, 1, tzinfo=KST).timestamp())
    rows, recs = [], []
    for d in range(5):
        for sym in range(40):
            for k in range(30):
                t = day0 + d * 86400 + 9 * 3600 + k * 60
                rows.append(("S%03d" % sym, t, datetime.fromtimestamp(t, KST).strftime("%Y-%m-%d %H:%M"),
                             float(k), float(k + 1), float(k) - .5, float(k) + .5, float(100 + d)))
                recs.append(("S%03d" % sym, t, t + 30))
    c.executemany("insert into candles_1m values (?,?,?,?,?,?,?,?)", rows)
    c.executemany("insert into bar_receipts values (?,?,?)", recs)
    c.executemany("insert into fetch_log values (?,?,?,?,?,?,?)",
                  [("S%03d" % i, "n%d" % i, "KOSPI", "2026-12-05", "ok", None, 30) for i in range(40)])
    c.commit(); c.close()
    (state / "check_heartbeat.log").write_text(
        datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST") + "\tquiet\t1s\n", encoding="utf-8")
    (state.parent / "meta.json").write_text(json.dumps(
        {"next_run_at": (datetime.now(timezone.utc) + timedelta(minutes=3)).strftime("%Y-%m-%dT%H:%M:%S.000000Z")}),
        encoding="utf-8")

    m = Market("kr", base=base)
    m.acquire_lock()
    results = {}
    try:
        phase_preflight(m, 3, 0, force=True)
        phase_snapshot(m)
        phase_build(m)
        st = phase_verify(m)
        results["pass_path_core"] = st["checks"]["core_pass"]
        st = phase_verifykey(m)
        results["pass_path_verify"] = st["checks"]["all_pass"]
        results["live_rows_kept"] = st["checks"]["live_rows"]
        results["part_rows"] = st["checks"]["part_rows"]
        results["live_min_day"] = st["checks"]["live_min_day"]
        # 불일치 주입: 파트에서 1행 삭제 → verify 실패해야 함
        part = Path(st["part"])
        pc = sqlite3.connect(str(part))
        pc.execute("delete from candles_1m where rowid=(select min(rowid) from candles_1m)")
        pc.commit(); pc.close()
        st2 = phase_verify(m)
        results["mismatch_detected"] = (not st2["checks"]["core_pass"])
        results["mismatch_failed_checks"] = [k for k, v in st2["checks"].items() if v is False]
        results["swap_blocked_on_mismatch"] = False
        try:
            phase_swap(m, apply=True)
        except Fail as e:
            results["swap_blocked_on_mismatch"] = True
            results["swap_blocked_reason"] = str(e)[:120]
        results["live_unchanged_after_block"] = (
            q1(ro(db), "select count(*) from candles_1m") == len(rows))
    finally:
        m.release_lock()
    results["all_ok"] = (results["pass_path_verify"] and results["mismatch_detected"]
                         and results["swap_blocked_on_mismatch"]
                         and results["live_unchanged_after_block"])
    print(json.dumps(results, ensure_ascii=False, indent=1))
    return 0 if results["all_ok"] else 1


# ---------------------------------------------------------------- main
def run_market(code, args):
    m = Market(code, base=args.base)
    m.acquire_lock()
    try:
        out = {}
        phases = (["preflight", "snapshot", "build", "verify", "verifykey", "swap", "post"]
                  if args.phase == "all" else [args.phase])
        for ph in phases:
            if ph == "preflight":
                st = phase_preflight(m, args.keep_days, args.threshold_mib, force=args.force)
                if not st["over_threshold"] and not args.force and args.phase != "plan":
                    out["skipped"] = "below_threshold"
                    return out
            elif ph == "snapshot":
                phase_snapshot(m)
            elif ph == "build":
                phase_build(m)
            elif ph == "verify":
                st = phase_verify(m)
                if not st["checks"].get("core_pass"):
                    out["verify_failed"] = True
                    if args.phase == "all":
                        return out
            elif ph == "verifykey":
                st = phase_verifykey(m)
                if not st["checks"]["all_pass"]:
                    out["verify_failed"] = True
                    if args.phase == "all":
                        return out
            elif ph == "swap":
                phase_swap(m, apply=args.apply)
            elif ph == "post":
                if args.apply:
                    st = load_state(m)
                    update_manifest(m, st)
                    phase_post(m)
        out["ok"] = True
        out["market"] = code
        if m.st.exists():
            st = load_state(m)
            out.update({k: st.get(k) for k in ("phase", "size_mib", "cutoff_day", "swap",
                                               "post_swap", "post_union", "precutover")})
            if st.get("checks"):
                out["checks_brief"] = {k: st["checks"].get(k) for k in
                                       ("all_pass", "live_rows", "part_rows", "live_bytes", "part_bytes")}
        return out
    finally:
        m.release_lock()


PHASE_ORDER = ["preflight", "snapshot", "build", "verify", "verifykey", "swap", "post"]


def next_phase_of(st):
    ph = (st or {}).get("phase")
    if not st or ph in (None, "init", "skipped", "done", "rolled_back"):
        return "preflight"
    if ph in PHASE_ORDER:
        i = PHASE_ORDER.index(ph) + 1
        return PHASE_ORDER[i] if i < len(PHASE_ORDER) else None
    return None


EXTRA_SERIES = ("ob", "micro")   # db_rotate_parts.py 어댑터가 담당(호가·마이크로구조)
P108_SERIES = "p108"             # p108_split.py 가 담당(연구 원장)


def _delegate_p108(args, threshold=None):
    """p108_engine.db 는 전용 엔진(research/p108_split.py)이 맡는다 — 같은 7단계 경계."""
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import p108_split as P108
    if getattr(args, "next", False):
        one = P108.run_next(args.base, args.apply, args.force, args.keep_days,
                            threshold, None, None)
        done = [dict(series="p108", **one)] if one else []
        rem = [dict(series="p108", next_phase=one.get("next"))] if one.get("next") else []
        return {"done": done, "remaining": rem}
    return []


def _delegate_parts(codes, args, threshold=None):
    """호가·마이크로 DB 는 공통 어댑터로 넘긴다(검증 단계·경계 동일).
    threshold=None 이면 시리즈별 기본값(390MiB)."""
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import db_rotate_parts as P
    if getattr(args, "next", False):
        return P.run_next_codes(list(codes), args.apply, args.force, args.keep_days, None, args.base)
    if args.phase == "plan":
        return P.plan_codes(list(codes), args.keep_days, threshold, args.base)
    return P.run_next_codes(list(codes), args.apply, args.force, args.keep_days, None, args.base)


def run_next(args):
    """각 시장의 '다음 단계' 하나씩만 실행하고 남은 일을 보고한다.
    셀·예약 실행 1회 상한(300초)을 넘지 않게 예약 액션이 이 모드를 반복 호출한다."""
    codes = list(MARKETS) if args.market == "all" else [args.market]
    done, todo = [], []
    for code in codes:
        m = Market(code, base=args.base)
        if not m.live.exists():
            todo.append({"market": code, "skipped": "no_live_db"})
            continue
        st = None
        if m.st.exists():
            try:
                st = load_state(m)
            except Exception:
                st = None
        ph = next_phase_of(st)
        if ph == "preflight" and (st or {}).get("phase") == "done":
            # 앞선 회차가 정상 종료된 상태 — 임계치를 다시 넘었을 때만 새 회차를 연다.
            if not args.force and size_mib(m.live) < args.threshold_mib:
                done.append({"market": code, "note": "last_cycle_done, below_threshold",
                             "mib": size_mib(m.live)})
                continue
        if ph is None:
            todo.append({"market": code, "phase": (st or {}).get("phase"), "note": "no_next_phase"})
            continue
        if args.apply is False and ph in ("preflight", "snapshot", "build", "verify", "verifykey"):
            pass  # 읽기 단계는 apply 없이도 수행(라이브 무변경)
        m.acquire_lock()
        try:
            if ph == "preflight":
                st = phase_preflight(m, args.keep_days, args.threshold_mib, force=args.force)
                if not st["plan"].get("drop_days"):
                    st["phase"] = "skipped"
                    save_state(m, st)
                    done.append({"market": code, "phase": "preflight", "result": "no_drop_days",
                                 "mib": st["size_mib"]})
                    continue
                if not st["over_threshold"] and not args.force:
                    st["phase"] = "skipped"
                    save_state(m, st)
                    done.append({"market": code, "phase": "preflight", "result": "below_threshold",
                                 "mib": st["size_mib"]})
                    continue
            elif ph == "snapshot":
                phase_snapshot(m)
            elif ph == "build":
                phase_build(m)
            elif ph == "verify":
                st = phase_verify(m, do_key=False)
                if not st["checks"].get("core_pass"):
                    done.append({"market": code, "phase": "verify", "result": "FAIL"})
                    todo.append({"market": code, "action": "수동 확인·rollback 불필요(라이브 무변경)"})
                    continue
            elif ph == "verifykey":
                st = phase_verifykey(m)
                if not st["checks"]["all_pass"]:
                    done.append({"market": code, "phase": "verifykey", "result": "FAIL"})
                    continue
            elif ph == "swap":
                phase_swap(m, apply=args.apply)
            elif ph == "post":
                if args.apply:
                    st = load_state(m)
                    update_manifest(m, st)
                    phase_post(m)
                else:
                    st = load_state(m)
                    st["phase"] = "done"
                    save_state(m, st)
        except Fail as e:
            done.append({"market": code, "ran": ph, "result": "FAIL", "error": str(e)[:300]})
            todo.append({"market": code, "retry_phase": ph})
            continue
        finally:
            m.release_lock()
        st = load_state(m) if m.st.exists() else {}
        done.append({"market": code, "ran": ph, "phase_now": st.get("phase"),
                     "mib": (size_mib(m.live) if m.live.exists() else None),
                     "next": next_phase_of(st)})
        if next_phase_of(st):
            todo.append({"market": code, "next_phase": next_phase_of(st)})
    if args.market == "all" and args.base == str(ROOT):
        try:
            extra = _delegate_parts(EXTRA_SERIES, args)
            done += extra.get("done", [])
            todo += extra.get("remaining", [])
        except Exception as e:
            todo.append({"series": "ob/micro", "delegate_error": "%s: %s" % (type(e).__name__, e)})
        try:
            extra = _delegate_p108(args, getattr(args, "threshold_user", None))
            done += extra.get("done", [])
            todo += extra.get("remaining", [])
        except Exception as e:
            todo.append({"series": "p108", "delegate_error": "%s: %s" % (type(e).__name__, e)})
    out = {"done": done, "remaining": todo, "nothing_to_do": not todo}
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


def _parts_argv(a, series):
    """db_auto_rotate_3m 의 옵션을 db_rotate_parts.main() 의 argv 로 옮긴다(진입점 하나 유지)."""
    v = ["--series", series, "--phase", a.phase]
    if a.apply:
        v.append("--apply")
    if a.force:
        v.append("--force")
    if a.keep_days:
        v += ["--keep-days", str(a.keep_days)]
    if a.threshold_mib is not None:
        v += ["--threshold-mib", str(a.threshold_mib)]
    v += ["--base", str(a.base)]
    if a.next:
        v.append("--next")
    return v


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", default="all", help="up|kr|us|ob|micro|p108|all")
    ap.add_argument("--phase", default="plan",
                    choices=["plan", "preflight", "snapshot", "build", "verify", "verifykey",
                             "swap", "post", "all"])
    ap.add_argument("--apply", action="store_true", help="실제 교체까지 실행")
    ap.add_argument("--force", action="store_true", help="임계치 미만이어도 실행")
    ap.add_argument("--keep-days", type=int, default=None)
    ap.add_argument("--threshold-mib", type=float, default=None, help="기본 400(3시장)·390(호가/마이크로)")
    ap.add_argument("--base", default=str(ROOT), help="격리 리허설 루트")
    ap.add_argument("--next", action="store_true", help="시장별 '다음 단계' 하나만 실행(예약 실행용)")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args()
    a.threshold_user = a.threshold_mib          # 사용자가 준 경우에만 전용 엔진에 그대로 넘긴다
    if a.selftest:
        sys.exit(selftest())
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    if a.market in EXTRA_SERIES:                      # 호가·마이크로: 어댑터가 전체 동작을 맡는다
        import db_rotate_parts as P
        sys.exit(P.main(_parts_argv(a, a.market)))
    if a.market == P108_SERIES:                       # 연구 원장: 전용 엔진이 전체 동작을 맡는다
        import p108_split as P108
        v = ["--base", str(a.base), "--phase", a.phase]
        if a.apply:
            v.append("--apply")
        if a.force:
            v.append("--force")
        if a.keep_days:
            v += ["--keep-days", str(a.keep_days)]
        if a.threshold_mib is not None:
            v += ["--threshold-mib", str(a.threshold_mib)]
        if a.next:
            v.append("--next")
        sys.exit(P108.main(v))
    if a.threshold_mib is None:                       # 3시장 기존 기본값 유지
        a.threshold_mib = DEFAULT_THRESHOLD_MIB
    if a.next:
        run_next(a)
        return
    codes = list(MARKETS) if a.market == "all" else [a.market]
    if a.phase == "plan":
        rep = []
        for c in codes:
            m = Market(c, base=a.base)
            if not m.live.exists():
                rep.append({"market": c, "missing": str(m.live)})
                continue
            p = plan(m, a.keep_days)
            p["over_threshold"] = p["mib"] >= a.threshold_mib
            p["needs_rotate"] = p["over_threshold"]
            rep.append(p)
        if a.market == "all":
            try:
                rep += _delegate_parts(EXTRA_SERIES, a)
            except Exception as e:
                rep.append({"series": "ob/micro", "delegate_error": str(e)[:200]})
            try:
                import p108_split as P108
                s108 = P108.Splitter(a.base, a.keep_days, getattr(a, "threshold_user", None))
                pl = s108.plan()
                rep.append({"series": "p108", "mib": pl["mib"], "threshold_mib": pl["threshold_mib"],
                            "keep_days": pl["keep_days"], "cutoff_day": pl["cutoff_day"],
                            "est_arch_mib": pl["est_arch_mib"],
                            "part_decision": pl["part_decision"],
                            "over_threshold": pl["over_threshold"]})
            except Exception as e:
                rep.append({"series": "p108", "delegate_error": str(e)[:200]})
        print(json.dumps(rep, ensure_ascii=False, indent=1))
        return
    for c in codes:
        try:
            out = run_market(c, a)
            print(json.dumps(out, ensure_ascii=False, default=str))
        except Fail as e:
            print(json.dumps({"market": c, "error": str(e)}, ensure_ascii=False))
            if len(codes) == 1:
                sys.exit(2)


if __name__ == "__main__":
    main()
