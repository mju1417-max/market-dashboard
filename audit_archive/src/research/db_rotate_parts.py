#!/usr/bin/env python3
"""상시 누적 DB 자동 분할 — **호가(upbit_ob_hf.db)·마이크로(upbit_micro.db) 어댑터**
(2026-12-12 정욱님 지시 "싹다 500언더로해서 연속되게해").

왜 이 파일이 있나
  · `research/db_auto_rotate_3m.py` 는 3시장 1분봉(`candles_1m` + `bar_receipts`) 전용으로
    검증이 촘촘히 박혀 있어, 스키마가 다른 호가/마이크로 DB 를 같은 코드로 돌리면 오히려
    그 검증을 깎아야 한다. 그래서 **같은 7단계 경계**(preflight→snapshot→build→verify→
    verifykey→swap→post)를 그대로 지키되 테이블 모양을 설정으로 받는 어댑터를 따로 둔다.
  · 진입점은 여전히 `db_auto_rotate_3m.py` 하나다(`--market ob|micro|all` 로 위임).

대상과 경계
  · ob   : `scheduled-actions/⚡-업비트-호가-고빈도-수집/state/upbit_ob_hf.db`
           main=`ob_hf`(WITHOUT ROWID, PK market,ts) · aux=`snaps`(PK snap_ts) · copy=`meta`
  · micro: `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db`
           main=`micro_5m`(WITHOUT ROWID, PK market,ts) · aux=`micro_runs`(PK run_ts) · copy=`micro_meta`
  · 임계치 기본 390MiB(목표: 어떤 파일도 500MiB 미만 유지) · 라이브에는 최근 3일(KST)만 남기고
    과거는 `state/archive/<prefix>_<cutoff>_<stamp>.db` 파트로 **무손실** 이동.
  · 삭제는 없다. 파트·절체 전 사본은 지우지 않는다(공간 3단계 원칙: 원자료 100% 보존·분할).

검증(교체 금지 조건)
  ① 일자별 행수·행 지문이 스냅숏 = 파트 ∪ 새 라이브 ② 일자 겹침 0 ③ 경계(파트 최대일 < 라이브 최소일)
  ④ quick_check/integrity_check ok ⑤ 스키마·인덱스 동일 ⑥ 키 EXCEPT(누락·추가·중복 0)
  ⑦ 두 파일 모두 512MiB 미만 ⑧ 스냅숏 대비 행수·영수증 합 일치.

사용
  python3 research/db_rotate_parts.py --series ob --phase plan
  python3 research/db_rotate_parts.py --series all --next --apply     # 시리즈별 다음 단계 하나
  python3 research/db_rotate_parts.py --selftest                      # 합성 ob DB 자체시험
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

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from db_auto_rotate_3m import (  # noqa: E402  (검증된 공통 도우미 재사용 — 정의를 하나로 유지)
    KST, LIMIT_MIB, Fail, log, now_kst, q1, ro, sha_file, size_mib,  # type: ignore
)

ROOT = Path("/workspace")
os.environ.setdefault("SQLITE_TMPDIR", str(ROOT / ".sqltmp"))
(ROOT / ".sqltmp").mkdir(parents=True, exist_ok=True)
DEFAULT_THRESHOLD_MIB = 390.0
SAMPLE_KEYS = 12
PHASE_ORDER = ["preflight", "snapshot", "build", "verify", "verifykey", "swap", "post"]

SERIES = {
    "ob": {
        "title": "업비트 호가 고빈도",
        "state": "scheduled-actions/⚡-업비트-호가-고빈도-수집/state",
        "live": "upbit_ob_hf.db",
        "main": "ob_hf",
        "key": "market",
        "ts": "ts",
        "ts_kind": "int",                 # INTEGER epoch
        "aux": [("snaps", "snap_ts")],    # 일자분할 보조 테이블(단일 컬럼 PK)
        "copy": ["meta"],                 # 양쪽에 전부 복제(작은 상태 테이블)
        "meta_table": "meta",
        "meta_rows_key": "rows_total",
        "part_prefix": "upbit_ob_hf_hist_pre",
        "manifest": "ob_history_manifest.json",
        "manifest_kind": "ob_history_manifest",
        "tz": "Asia/Seoul",
        "tz_label": "KST",
        "keep_days": 6,          # 종전 7일 보관과 비슷한 직접 조회 창(라이브에서 바로 읽는 코드 호환)
        "rowid": False,
        "journal": "delete",
        "threshold_mib": 390.0,
        "views": {"ob_hf": "ob_hf_all", "snaps": "snaps_all"},
    },
    "micro": {
        "title": "업비트 마이크로구조 5분",
        "state": "scheduled-actions/📈-업비트-모의투자-분석/state",
        "live": "upbit_micro.db",
        "main": "micro_5m",
        "key": "market",
        "ts": "ts",
        "ts_kind": "int",
        "aux": [("micro_runs", "run_ts")],
        "copy": ["micro_meta"],
        "meta_table": "micro_meta",
        "meta_rows_key": "rows_total",
        "part_prefix": "upbit_micro_hist_pre",
        "manifest": "micro_history_manifest.json",
        "manifest_kind": "micro_history_manifest",
        "tz": "Asia/Seoul",
        "tz_label": "KST",
        "keep_days": 7,          # 일주일은 라이브에 그대로 둔다(직접 조회 코드 호환)
        "rowid": False,
        "journal": "delete",
        "threshold_mib": 390.0,
        "views": {"micro_5m": "micro_5m_all", "micro_runs": "micro_runs_all"},
    },
}


class Series:
    def __init__(self, code, base=ROOT):
        c = SERIES[code]
        self.code = code
        self.cfg = c
        self.base = Path(base)
        self.state = self.base / c["state"]
        self.live = self.state / c["live"]
        self.arch = self.state / "archive"
        self.work = self.state / ".dbrotate"
        self.lock = self.work / ("rotate_%s.lock" % code)
        self.st = self.work / ("state_%s.json" % code)
        self.manifest = self.arch / c["manifest"]
        self.tz = ZoneInfo(c["tz"])
        self.main = c["main"]
        self.key = c["key"]
        self.ts = c["ts"]
        self.aux = list(c.get("aux") or [])
        self.copyt = list(c.get("copy") or [])
        self.action_dir = self.state.parent
        self.hb = self.state / "check_heartbeat.log"
        self.meta = self.action_dir / "meta.json"
        self.work.mkdir(parents=True, exist_ok=True)
        self._daycache = {}

    # ── 시각
    def to_utc(self, v):
        if isinstance(v, (int, float)):
            return int(v)
        s = str(v).strip()
        if s.isdigit():
            return int(s)
        s = s.replace("Z", "")
        if len(s) == 16:
            s += ":00"
        return int(datetime.fromisoformat(s).replace(tzinfo=timezone.utc).timestamp())

    def day_key(self, v):
        t = self.to_utc(v)
        c = self._daycache.get(t)
        if c is None:
            c = self._daycache[t] = datetime.fromtimestamp(t, self.tz).strftime("%Y-%m-%d")
        return c

    def day_start_utc(self, day_str):
        return int(datetime.strptime(day_str, "%Y-%m-%d").replace(tzinfo=self.tz).timestamp())

    def cutoff_value(self, epoch):
        return int(epoch)

    # ── 스키마
    def schema(self, con):
        return [tuple(r) for r in con.execute(
            "select type, name, tbl_name, sql from sqlite_master "
            "where sql is not null and name not like 'sqlite_%' order by type, name")]

    def tables(self, con):
        return [r[0] for r in con.execute(
            "select name from sqlite_master where type='table' and name not like 'sqlite_%' order by name")]

    def columns(self, con, table):
        return [r[1] for r in con.execute("pragma table_info(%s)" % table)]

    # ── 잠금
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

    # ── 수집기 유휴
    def idle(self, need_s=120, max_hb_age=90):
        """직전 수집 회차가 방금(<=max_hb_age초) 끝났고, 다음 예약까지 need_s 이상 남았을 때만 참.

        호가·마이크로 수집기는 5분 회차 안에서 40~50초만 DB 를 쓴다. '방금 끝났다'를 요구하면
        회차가 **진행 중**인 창(하트비트가 아직 없는 4분)을 피할 수 있다 — 그 창에서 교체하면
        수집기가 옛 inode 에 쓰고 그 회차 데이터가 사라진다.
        """
        now = time.time()
        nxt = None
        m = {}
        try:
            m = json.loads(self.meta.read_text(encoding="utf-8"))
            ra = m.get("next_run_at")
            if ra:
                nxt = datetime.fromisoformat(ra.replace("Z", "+00:00")).timestamp()
        except Exception:
            m = {}
        age = None
        interval = 300.0
        try:
            lines = self.hb.read_text(encoding="utf-8", errors="replace").strip().splitlines()
            tm = []
            for ln in lines[-60:]:
                p = ln.split("\t")
                if not p:
                    continue
                try:
                    tm.append(datetime.strptime(p[0].strip(), "%Y-%m-%d %H:%M:%S KST")
                              .replace(tzinfo=KST).timestamp())
                except ValueError:
                    pass
            if tm:
                age = now - tm[-1]
            if len(tm) >= 3:
                gaps = sorted(b - a for a, b in zip(tm, tm[1:]) if 30 < b - a < 1800)
                if gaps:
                    interval = gaps[len(gaps) // 2]
        except Exception:
            pass
        side = self.blocking_sidecars()
        # ② 하트비트가 낡았어도 **파일에 5분 이상 쓰기가 없으면** 수집기가 멈춘 것으로 본다.
        #    (수집기가 살아 있으면 5분 회차 안에 반드시 한 번은 쓴다. 죽은 수집기 때문에
        #     교체가 영원히 막히는 것을 피하면서, 진행 중 회차(첫 20초에 씀)는 피한다.)
        try:
            quiet_s = now - os.path.getmtime(self.live)
        except OSError:
            quiet_s = None
        by_hb = (age is not None and 0 <= age <= max_hb_age
                 and (nxt is None or nxt - now >= need_s))
        by_quiet = (quiet_s is not None and quiet_s >= 300
                    and (nxt is None or nxt - now >= 0 or now - nxt >= 60))
        ok = bool((by_hb or by_quiet) and not side)
        return {"ok": ok, "via": ("hb" if by_hb else ("quiet_mtime" if by_quiet else None)),
                "now": round(now, 1),
                "next_run_in": (round(nxt - now, 1) if nxt else None),
                "hb_age": (round(age, 1) if age is not None else None),
                "file_quiet_s": (round(quiet_s, 1) if quiet_s is not None else None),
                "interval_s": round(interval, 1), "sidecars": side,
                "next_run_at": m.get("next_run_at")}

    def wait_idle(self, max_wait=240, need_s=120, max_hb_age=90):
        t0 = time.time()
        while time.time() - t0 < max_wait:
            info = self.idle(need_s, max_hb_age)
            if info["ok"]:
                return info
            time.sleep(min(15, max(1, max_wait - (time.time() - t0))))
        raise Fail("수집기 유휴 창을 %.0f초 안에 못 잡음: %s" % (max_wait, self.idle(need_s, max_hb_age)))

    def sidecars(self):
        out = []
        now = time.time()
        for suf in ("-wal", "-shm", "-journal"):
            p = Path(str(self.live) + suf)
            if not p.exists():
                continue
            st = p.stat()
            if suf == "-shm" and st.st_size <= 32768 * 4:
                continue
            if suf == "-wal" and st.st_size == 0:
                continue
            if suf == "-journal" and (now - st.st_mtime) > 60:
                continue
            out.append({"file": p.name, "bytes": st.st_size})
        return out

    def blocking_sidecars(self):
        return self.sidecars()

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


# ──────────────────────────────────────────────────────────────── plan
def plan(s: Series, keep_days=None):
    keep_days = int(keep_days or s.cfg["keep_days"])
    con = ro(s.live)
    try:
        per = {}
        mx = None
        for (v, n) in con.execute("select %s, count(*) from %s group by 1" % (s.ts, s.main)):
            k = s.day_key(v)
            per[k] = per.get(k, 0) + n
            mx = v if mx is None or s.to_utc(v) > s.to_utc(mx) else mx
        rows = q1(con, "select count(*) from %s" % s.main)
        aux_rows = {}
        for t, tsc in s.aux:
            if t in s.tables(con):
                aux_rows[t] = q1(con, "select count(*) from %s" % t)
        copy_rows = {t: q1(con, "select count(*) from %s" % t)
                     for t in s.copyt if t in s.tables(con)}
    finally:
        con.close()
    days = sorted(per)
    keep = days[-keep_days:] if days else []
    drop = days[:-keep_days] if days else []
    size = os.path.getsize(s.live)
    keep_rows = sum(per.get(d, 0) for d in keep)
    drop_rows = sum(per.get(d, 0) for d in drop)
    cut_day = keep[0] if keep else None
    return {
        "series": s.code, "live": str(s.live), "bytes": size, "mib": round(size / 1048576, 2),
        "rows": rows, "aux_rows": aux_rows, "copy_rows": copy_rows,
        "max_day": (s.day_key(mx) if mx is not None else None),
        "days": days, "keep_days": keep, "drop_days": drop, "cutoff_day": cut_day,
        "cutoff": (s.cutoff_value(s.day_start_utc(cut_day)) if cut_day else None),
        "keep_rows": keep_rows, "drop_rows": drop_rows,
        "est_live_mib": round(keep_rows / max(1, rows) * size / 1048576, 1),
        "est_part_mib": round(drop_rows / max(1, rows) * size / 1048576, 1),
        "mib_until_500": round(500.0 - size / 1048576, 2),
        "mib_until_cap": round(LIMIT_MIB - size / 1048576, 2),
    }


# ──────────────────────────────────────────────────────────────── snapshot
def phase_snapshot(s: Series):
    st = load_state(s)
    stamp = st["stamp"]
    snap = s.work / ("snapshot_%s_%s.db" % (s.code, stamp))
    if snap.exists():
        snap.unlink()
    before = (os.path.getsize(s.live), os.path.getmtime(s.live))
    src = sqlite3.connect(str(s.live), timeout=60)
    src.execute("PRAGMA busy_timeout=60000")
    dst = sqlite3.connect(str(snap))
    src.backup(dst, pages=4096)
    dst.close()
    src.close()
    after = (os.path.getsize(s.live), os.path.getmtime(s.live))
    c = ro(snap)
    snap_rows = q1(c, "select count(*) from %s" % s.main)
    snap_aux = {t: (q1(c, "select count(*) from %s" % t) if t in s.tables(c) else None)
                for t, _ in s.aux}
    c.close()
    st.update(snapshot=str(snap), snapshot_bytes=os.path.getsize(snap), snapshot_rows=snap_rows,
              snapshot_aux=snap_aux, live_untouched=(before == after), phase="snapshot")
    save_state(s, st)
    log("snapshot", series=s.code, file=snap.name, mib=size_mib(snap), rows=snap_rows,
        aux=snap_aux, live_untouched=st["live_untouched"])
    if not st["live_untouched"]:
        log("WARN 원본 mtime/size 변동 — 수집기가 쓰는 중이었을 수 있음(스냅숏 자체는 일관)")
    return st


# ──────────────────────────────────────────────────────────────── build
def phase_build(s: Series):
    st = load_state(s)
    snap = Path(st["snapshot"])
    if not snap.exists():
        raise Fail("snapshot missing")
    cut_day = st["plan"]["cutoff_day"]
    if not st["plan"].get("drop_days"):
        raise Fail("아카이브로 넘길 일자가 없음 — 분할하지 않는다")
    cutoff = s.cutoff_value(s.day_start_utc(cut_day))
    stamp = st["stamp"]
    src = ro(snap)
    ddl_all = s.schema(src)
    tables = s.tables(src)
    tinfo = {t: s.columns(src, t) for t in tables}
    ddl_tables = [sql for (ty, name, tbl, sql) in ddl_all if ty == "table"]
    ddl_indexes = [sql for (ty, name, tbl, sql) in ddl_all if ty == "index"]
    page_size = q1(src, "PRAGMA page_size")
    user_ver = q1(src, "PRAGMA user_version")
    app_id = q1(src, "PRAGMA application_id")

    part_name = "%s%s_%s.db" % (s.cfg["part_prefix"], cut_day.replace("-", ""),
                                datetime.now(KST).strftime("%Y%m%dT%H%M%S"))
    part = s.arch / part_name
    new_live = s.work / ("newlive_%s_%s.db" % (s.code, stamp))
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
        for ddl in ddl_tables:
            c.execute(ddl)
        if user_ver:
            c.execute("PRAGMA user_version=%d" % user_ver)
        if app_id:
            c.execute("PRAGMA application_id=%d" % app_id)
        c.commit()
        return c

    P, L = open_new(part), open_new(new_live)
    t0 = time.time()
    stats = {}
    # main 테이블 일자분할
    cols = tinfo[s.main]
    sel_idx = {c: i for i, c in enumerate(cols)}
    ts_i = sel_idx[s.ts]
    icols = ",".join("?" * len(cols))
    sql_c = "insert or replace into %s values (%s)" % (s.main, icols)
    n = 0
    cur = src.execute("select %s from %s" % (",".join(cols), s.main))
    while True:
        rows = cur.fetchmany(50000)
        if not rows:
            break
        po, lo = [], []
        for r in rows:
            (po if s.to_utc(r[ts_i]) < cutoff else lo).append(r)
        if po:
            P.executemany(sql_c, po)
        if lo:
            L.executemany(sql_c, lo)
        n += len(rows)
        if n % 500000 == 0:
            P.commit(); L.commit()
            log("build main", series=s.code, rows=n, sec=round(time.time() - t0, 1))
    P.commit(); L.commit()
    stats["main_rows"] = n
    # 보조 테이블(각자 ts 컬럼 기준)
    for t, tsc in s.aux:
        if t not in tables:
            stats[t] = None
            continue
        tc = tinfo[t]
        ti = tc.index(tsc)
        sqlx = "insert or replace into %s values (%s)" % (t, ",".join("?" * len(tc)))
        m = 0
        rows = src.execute("select %s from %s" % (",".join(tc), t)).fetchall()
        po = [r for r in rows if s.to_utc(r[ti]) < cutoff]
        lo = [r for r in rows if s.to_utc(r[ti]) >= cutoff]
        if po:
            P.executemany(sqlx, po)
        if lo:
            L.executemany(sqlx, lo)
        P.commit(); L.commit()
        stats[t] = m = len(rows)
        log("build aux", series=s.code, table=t, rows=m, part=len(po), live=len(lo))
    # 작은 상태 테이블은 양쪽 복제
    for t in s.copyt:
        if t not in tables:
            continue
        tc = tinfo[t]
        rows = src.execute("select %s from %s" % (",".join(tc), t)).fetchall()
        sqlx = "insert or replace into %s values (%s)" % (t, ",".join("?" * len(tc)))
        if rows:
            P.executemany(sqlx, rows)
            L.executemany(sqlx, rows)
        P.commit(); L.commit()
    for ddl in ddl_indexes:
        try:
            P.execute(ddl); L.execute(ddl)
        except sqlite3.OperationalError as e:
            if "already exists" not in str(e):
                raise
    P.commit(); L.commit()
    try:
        L.execute("PRAGMA journal_mode=%s" % s.cfg["journal"].upper()).fetchone()
    except sqlite3.OperationalError:
        pass
    L.commit()
    P.close(); L.close(); src.close()

    st.update(part=str(part), new_live=str(new_live), cutoff=cutoff, cutoff_day=cut_day,
              build=stats, build_s=round(time.time() - t0, 1), phase="build")
    save_state(s, st)
    log("build done", series=s.code, part=part.name, part_mib=size_mib(part),
        new_mib=size_mib(new_live), rows=n, sec=st["build_s"])
    return st


# ──────────────────────────────────────────────────────────────── hashes
def day_hashes(path, s: Series, table, ts_col, order_cols):
    con = ro(path)
    cols = s.columns(con, table)
    ts_i = cols.index(ts_col)
    cur = con.execute("select %s from %s order by %s" % (",".join(cols), table, order_cols))
    out = {}
    t0 = time.time()
    total = 0
    while True:
        rows = cur.fetchmany(100000)
        if not rows:
            break
        for r in rows:
            d = s.day_key(r[ts_i])
            e = out.get(d)
            if e is None:
                e = out[d] = [0, hashlib.sha256()]
            e[0] += 1
            e[1].update(("|".join(map(str, r)) + "\n").encode())
        total += len(rows)
    con.close()
    log("hash", file=Path(path).name, table=table, rows=total, sec=round(time.time() - t0, 1))
    return {d: {"rows": v[0], "sha": v[1].hexdigest()} for d, v in out.items()}


def _cmp_table(name, hs, hp, hl, checks, key):
    days = set(hs) | set(hp) | set(hl)
    union_rows = {d: hp.get(d, {}).get("rows", 0) + hl.get(d, {}).get("rows", 0) for d in days}
    checks["%s_days_equal" % key] = (set(hs) == set(hp) | set(hl))
    checks["%s_rows_union_equal" % key] = all(union_rows[d] == hs[d]["rows"] for d in days)
    checks["%s_payload_sha_equal" % key] = all(
        next((x["sha"] for x in (hp.get(d), hl.get(d)) if x), None) == hs[d]["sha"] for d in hs)
    checks["%s_no_day_overlap" % key] = not [d for d in days if d in hp and d in hl]
    return checks


def phase_verify(s: Series, do_key=True):
    st = load_state(s)
    snap, part, new_live = Path(st["snapshot"]), Path(st["part"]), Path(st["new_live"])
    checks = {}
    t0 = time.time()
    hs = day_hashes(snap, s, s.main, s.ts, "%s, %s" % (s.key, s.ts))
    hp = day_hashes(part, s, s.main, s.ts, "%s, %s" % (s.key, s.ts))
    hl = day_hashes(new_live, s, s.main, s.ts, "%s, %s" % (s.key, s.ts))
    _cmp_table("main", hs, hp, hl, checks, "candles")
    for t, tsc in s.aux:
        if t not in s.tables(ro(part)):
            continue
        a = day_hashes(snap, s, t, tsc, tsc)
        b = day_hashes(part, s, t, tsc, tsc)
        c = day_hashes(new_live, s, t, tsc, tsc)
        _cmp_table("main", a, b, c, checks, t)
    checks["boundary"] = {"live_days": sorted(hl), "part_days": sorted(hp),
                          "cutoff_day": st["cutoff_day"]}
    checks["boundary_no_overlap"] = ((not hl) or (not hp) or (max(hp) < min(hl)))
    checks["live_min_day"] = (min(hl) if hl else None)

    def integrity(p):
        c = sqlite3.connect("file:%s?mode=ro" % p, uri=True)
        r = [x[0] for x in c.execute("PRAGMA integrity_check")]
        c.close()
        return r

    checks["integrity_live"] = integrity(new_live)
    checks["integrity_part"] = integrity(part)
    snap_schema = s.schema(ro(snap))
    live_schema = s.schema(ro(new_live))
    part_schema = s.schema(ro(part))
    checks["schema_tables_equal"] = ([x for x in snap_schema if x[0] == "table"]
                                     == [x for x in live_schema if x[0] == "table"])
    checks["indexes_equal"] = (sorted(x[1] for x in snap_schema if x[0] == "index")
                               == sorted(x[1] for x in live_schema if x[0] == "index"))
    checks["part_indexes_equal"] = (sorted(x[1] for x in snap_schema if x[0] == "index")
                                    == sorted(x[1] for x in part_schema if x[0] == "index"))
    cl, cp = ro(new_live), ro(part)
    checks["copy_tables_equal"] = {}
    for t in s.copyt:
        a = q1(ro(snap), "select count(*) from %s" % t) if t in s.tables(ro(snap)) else None
        b = q1(cl, "select count(*) from %s" % t) if t in s.tables(cl) else None
        checks["copy_tables_equal"][t] = {"snapshot": a, "live": b, "equal": a == b}
    checks["live_rows"] = q1(cl, "select count(*) from %s" % s.main)
    checks["part_rows"] = q1(cp, "select count(*) from %s" % s.main)
    checks["aux_live"] = {t: (q1(cl, "select count(*) from %s" % t) if t in s.tables(cl) else None)
                          for t, _ in s.aux}
    checks["aux_part"] = {t: (q1(cp, "select count(*) from %s" % t) if t in s.tables(cp) else None)
                          for t, _ in s.aux}
    cl.close(); cp.close()
    checks["live_bytes"] = os.path.getsize(new_live)
    checks["part_bytes"] = os.path.getsize(part)
    checks["live_under_cap"] = checks["live_bytes"] <= LIMIT_MIB * 1048576
    checks["part_under_cap"] = checks["part_bytes"] <= LIMIT_MIB * 1048576
    checks["sum_rows_equal"] = (checks["live_rows"] + checks["part_rows"] == st["snapshot_rows"])
    checks["sum_aux_equal"] = all(
        (checks["aux_live"].get(t) or 0) + (checks["aux_part"].get(t) or 0)
        == (st["snapshot_aux"].get(t) or 0) for t, _ in s.aux)

    # 키 EXCEPT (별도 phase 로 분리)
    if do_key:
        checks.update(_key_check(s, snap, part, new_live))
    else:
        checks["key_union"] = {"done": False, "pending": True}
    checks["key_union_ok"] = bool(checks["key_union"].get("done") and all(
        checks["key_union"].get(k) == 0 for k in
        ("duplicate_keys", "keys_missing_from_output", "keys_extra_in_output",
         "aux_missing", "aux_extra")))
    core = all([
        checks["candles_rows_union_equal"], checks["candles_payload_sha_equal"],
        checks["candles_no_day_overlap"], checks["boundary_no_overlap"],
        checks["integrity_live"] == ["ok"], checks["integrity_part"] == ["ok"],
        checks["schema_tables_equal"], checks["indexes_equal"], checks["part_indexes_equal"],
        checks["live_under_cap"], checks["part_under_cap"],
        checks["sum_rows_equal"], checks["sum_aux_equal"],
    ]) and all(checks["%s_rows_union_equal" % t] and checks["%s_payload_sha_equal" % t]
               for t, _ in s.aux)
    checks["core_pass"] = bool(core)
    checks["all_pass"] = bool(core and checks["key_union_ok"])
    st.update(checks=checks, verify_s=round(time.time() - t0, 1), phase="verify")
    save_state(s, st)
    log("verify", series=s.code, all_pass=checks["all_pass"], core_pass=core,
        key_pending=not do_key, live_mib=size_mib(new_live), part_mib=size_mib(part),
        live_rows=checks["live_rows"], part_rows=checks["part_rows"], sec=st["verify_s"])
    if not checks["all_pass"]:
        log("VERIFY FAIL", series=s.code, failed=[k for k, v in checks.items() if v is False])
    return st


def _key_check(s: Series, snap, part, new_live):
    t1 = time.time()
    kc, ts = s.key, s.ts
    try:
        c = sqlite3.connect(str(new_live), timeout=60)
        c.execute("PRAGMA busy_timeout=60000")
        c.execute("ATTACH DATABASE ? AS part", ("file:%s?mode=ro" % part,))
        c.execute("ATTACH DATABASE ? AS snap", ("file:%s?mode=ro" % snap,))
        out = {"done": True}
        q = "select count(*) from (%s)"
        n_union = c.execute(q % ("select %s,%s from main.%s union all "
                                 "select %s,%s from part.%s"
                                 % (kc, ts, s.main, kc, ts, s.main))).fetchone()[0]
        n_dist = c.execute(q % ("select %s,%s from main.%s union "
                                "select %s,%s from part.%s"
                                % (kc, ts, s.main, kc, ts, s.main))).fetchone()[0]
        out["duplicate_keys"] = n_union - n_dist
        out["keys_missing_from_output"] = c.execute(q % (
            "select %s,%s from snap.%s except select %s,%s from main.%s "
            "except select %s,%s from part.%s"
            % (kc, ts, s.main, kc, ts, s.main, kc, ts, s.main))).fetchone()[0]
        out["keys_extra_in_output"] = c.execute(q % (
            "select %s,%s from main.%s except select %s,%s from snap.%s"
            % (kc, ts, s.main, kc, ts, s.main))).fetchone()[0] + c.execute(q % (
                "select %s,%s from part.%s except select %s,%s from snap.%s"
                % (kc, ts, s.main, kc, ts, s.main))).fetchone()[0]
        am, ae = 0, 0
        for t, tsc in s.aux:
            am += c.execute(q % ("select %s from snap.%s except select %s from main.%s "
                                 "except select %s from part.%s"
                                 % (tsc, t, tsc, t, tsc, t))).fetchone()[0]
            ae += c.execute(q % ("select %s from main.%s except select %s from snap.%s"
                                 % (tsc, t, tsc, t))).fetchone()[0]
            ae += c.execute(q % ("select %s from part.%s except select %s from snap.%s"
                                 % (tsc, t, tsc, t))).fetchone()[0]
        out["aux_missing"], out["aux_extra"] = am, ae
        out["sec"] = round(time.time() - t1, 1)
        c.close()
        return {"key_union": out}
    except Exception as e:
        return {"key_union": {"done": False, "error": str(e), "sec": round(time.time() - t1, 1)}}


def phase_verifykey(s: Series):
    st = load_state(s)
    ch = st.get("checks") or {}
    if not ch.get("core_pass"):
        raise Fail("core verify 미통과 — key 검증 불필요/불가")
    ch.update(_key_check(s, Path(st["snapshot"]), Path(st["part"]), Path(st["new_live"])))
    ch["key_union_ok"] = bool(ch["key_union"].get("done") and all(
        ch["key_union"].get(k) == 0 for k in
        ("duplicate_keys", "keys_missing_from_output", "keys_extra_in_output",
         "aux_missing", "aux_extra")))
    ch["all_pass"] = bool(ch.get("core_pass") and ch["key_union_ok"])
    st["checks"] = ch
    st["phase"] = "verifykey"
    save_state(s, st)
    log("verify-key", series=s.code, key_ok=ch["key_union_ok"], all_pass=ch["all_pass"],
        **{k: ch["key_union"].get(k) for k in
           ("duplicate_keys", "keys_missing_from_output", "keys_extra_in_output",
            "aux_missing", "aux_extra", "sec")})
    return st


# ──────────────────────────────────────────────────────────────── swap
def phase_swap(s: Series, apply=True):
    st = load_state(s)
    if not st.get("checks", {}).get("all_pass"):
        raise Fail("verify 미통과 — 교체 금지")
    new_live, part = Path(st["new_live"]), Path(st["part"])
    if not apply:
        log("dry-run: swap 생략", series=s.code, new_live=str(new_live))
        return st

    pre = s.arch / ("%s_precutover_%s.db" % (s.cfg["live"].replace(".db", ""),
                                             datetime.now(KST).strftime("%Y%m%dT%H%M%S")))
    info = s.wait_idle(240, need_s=120, max_hb_age=90)
    ck = s.checkpoint()
    shutil.copy2(s.live, pre)
    ok_copy = os.path.getsize(pre) == os.path.getsize(s.live)
    st["precutover"] = {"path": str(pre), "bytes": os.path.getsize(pre),
                        "sha256": sha_file(pre), "size_match": ok_copy, "checkpoint": ck}
    log("precutover", series=s.code, file=pre.name, mib=size_mib(pre), size_match=ok_copy)
    if not ok_copy:
        raise Fail("절체 전 사본 크기 불일치 — swap 중단")

    info = s.wait_idle(240, need_s=120, max_hb_age=90)
    con = sqlite3.connect(str(s.live), timeout=20)
    con.execute("PRAGMA busy_timeout=20000")
    con.execute("BEGIN IMMEDIATE")
    try:
        cols = s.columns(con, s.main)
        new = sqlite3.connect(str(new_live))
        new.execute("PRAGMA busy_timeout=20000")
        if s.cfg.get("rowid"):
            snapc = ro(st["snapshot"])
            mark = q1(snapc, "select max(rowid) from %s" % s.main)
            sel = "select %s from %s where rowid > ?" % (",".join(cols), s.main)
            snapc.close()
        else:
            # WITHOUT ROWID: (key,ts) PK — 스냅숏의 최대 ts 이후 행이 스냅숏에 없다.
            snapc = ro(st["snapshot"])
            mark = q1(snapc, "select max(%s) from %s" % (s.ts, s.main))
            sel = "select %s from %s where %s > ?" % (",".join(cols), s.main, s.ts)
            snapc.close()
        cur = con.execute(sel, (mark or 0,))
        ins = 0
        while True:
            rows = cur.fetchmany(20000)
            if not rows:
                break
            new.executemany("insert or replace into %s values (%s)"
                            % (s.main, ",".join("?" * len(cols))), rows)
            ins += len(rows)
        aux_ins = {}
        for t, tsc in s.aux:
            if t not in s.tables(con):
                continue
            tc = s.columns(con, t)
            sc = ro(st["snapshot"])
            try:
                m2 = q1(sc, "select max(%s) from %s" % (tsc, t))
            except sqlite3.Error:
                m2 = None
            sc.close()
            rcur = con.execute("select %s from %s where %s > ?" % (",".join(tc), t, tsc), (m2 or 0,))
            k = 0
            while True:
                rows = rcur.fetchmany(20000)
                if not rows:
                    break
                new.executemany("insert or replace into %s values (%s)"
                                % (t, ",".join("?" * len(tc))), rows)
                k += len(rows)
            aux_ins[t] = k
        for t in s.copyt:
            try:
                tc = s.columns(new, t)
                rows = con.execute("select %s from %s" % (",".join(tc), t)).fetchall()
                new.executemany("insert or replace into %s values (%s)"
                                % (t, ",".join("?" * len(tc))), rows)
            except sqlite3.Error:
                pass
        new.commit()
        nb = os.path.getsize(new_live)
        if nb > LIMIT_MIB * 1048576:
            new.close(); con.execute("ROLLBACK"); con.close()
            raise Fail("새 라이브가 상한 초과: %.2fMiB" % (nb / 1048576))
        new.close()
        for suf in ("-wal", "-shm"):
            p = Path(str(s.live) + suf)
            if p.exists():
                try:
                    p.unlink()
                except OSError:
                    pass
        os.replace(str(new_live), str(s.live))
        con.execute("COMMIT")
        st["swap"] = {"inflow_rows": ins, "inflow_aux": aux_ins,
                      "live_bytes_before": os.path.getsize(pre), "live_bytes_after": nb,
                      "at": now_kst(), "idle": info}
        log("swapped", series=s.code, inflow=ins, inflow_aux=aux_ins,
            live_mib=round(nb / 1048576, 2))
    except Exception:
        try:
            con.execute("ROLLBACK")
        except Exception:
            pass
        raise
    finally:
        con.close()

    c = ro(s.live)
    live_rows = q1(c, "select count(*) from %s" % s.main)
    live_min = q1(c, "select min(%s) from %s" % (s.ts, s.main))
    live_max = q1(c, "select max(%s) from %s" % (s.ts, s.main))
    integ = [r[0] for r in c.execute("PRAGMA integrity_check")]
    c.close()
    st["post_swap"] = {"live_rows": live_rows,
                       "live_min_day": (s.day_key(live_min) if live_min else None),
                       "live_max_day": (s.day_key(live_max) if live_max else None),
                       "integrity": integ, "mib": size_mib(s.live)}
    st["phase"] = "swap"
    save_state(s, st)
    log("post-swap read", series=s.code,
        **{k: st["post_swap"][k] for k in ("live_rows", "live_min_day", "integrity", "mib")})
    if integ != ["ok"] or live_rows < st["checks"]["live_rows"]:
        log("POST CHECK FAIL — rollback", series=s.code)
        rollback(s, st, "post-check failed")
        raise Fail("post check 실패 → rollback 완료")
    return st


def rollback(s: Series, st, reason):
    pre = Path(st["precutover"]["path"])
    if not pre.exists():
        raise Fail("rollback 불가: 절체 전 사본 없음")
    for suf in ("-wal", "-shm"):
        p = Path(str(s.live) + suf)
        if p.exists():
            p.unlink()
    os.replace(str(pre), str(s.live))
    st["rollback"] = {"at": now_kst(), "reason": reason, "restored_from": str(pre)}
    st["phase"] = "rolled_back"
    save_state(s, st)
    log("ROLLBACK", series=s.code, reason=reason, restored=str(pre))


# ──────────────────────────────────────────────────────────────── manifest + post
def update_manifest(s: Series, st):
    man = {}
    if s.manifest.exists():
        try:
            man = json.loads(s.manifest.read_text(encoding="utf-8"))
        except ValueError:
            man = {}
        bak = s.arch / ("%s_%s.json" % (s.manifest.stem, datetime.now(KST).strftime("%Y%m%dT%H%M%S")))
        shutil.copy2(s.manifest, bak)
    part = Path(st["part"])
    lst = [part.name] + [Path(p).name for p in man.get("parts", []) if Path(p).name != part.name]
    lst = [p for p in lst if (s.arch / p).exists()]
    man.setdefault("kind", s.cfg["manifest_kind"])
    man["version"] = int(man.get("version") or 1) + 1
    man["live"] = s.cfg["live"]
    man["parts"] = lst
    man["updated_at_kst"] = now_kst()
    man["note"] = ("%s 통합 조회(research/ob_history.py)가 ATTACH 할 이력 파트의 우선순위 목록. "
                   "앞선 파트가 같은 키에서 이긴다. 라이브(최근 %d일)가 항상 이긴다."
                   % (s.cfg["title"], int(s.cfg["keep_days"])))
    man["tables"] = {"main": s.main, "key": s.key, "ts": s.ts,
                     "aux": [t for t, _ in s.aux], "copy": s.copyt}
    entry = {"at_kst": now_kst(), "part": part.name, "cutoff": st["cutoff_day"],
             "cutoff_tz": s.cfg["tz_label"], "live_rows": st["checks"]["live_rows"],
             "part_rows": st["checks"]["part_rows"], "live_mib": size_mib(s.live),
             "part_mib": size_mib(part),
             "inflow_rows": st.get("swap", {}).get("inflow_rows"),
             "verified": "day_rows+payload_sha+aux_sha+key_except+integrity"}
    hist = man.get("history") or []
    hist.append(entry)
    man["history"] = hist[-60:]
    man["live_rows"] = st["checks"]["live_rows"]
    man["parts_rows_sum"] = sum(q1(ro(s.arch / p), "select count(*) from %s" % s.main)
                                for p in lst)
    man["parts_count"] = len(lst)
    tmp = s.manifest.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(man, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, s.manifest)
    st["manifest"] = {"path": str(s.manifest), "parts": len(lst), "entry": entry}
    save_state(s, st)
    log("manifest updated", series=s.code, parts=len(lst), cutoff=st["cutoff_day"])
    return man


def sample_keys(con, s: Series, limit=400):
    keys = [r[0] for r in con.execute("select distinct %s from %s order by 1 limit %d"
                                      % (s.key, s.main, limit))]
    if not keys:
        return []
    step = max(1, len(keys) // SAMPLE_KEYS)
    return keys[::step][:SAMPLE_KEYS]


def sample_union_hash(s: Series, live, parts, keys):
    """선택 종목 전 이력을 라이브+파트 합집합으로 지문화(라이브 우선)."""
    if not keys:
        return {"keys": 0, "rows": 0, "sha": None}
    con = ro(live)
    for i, p in enumerate(parts):
        con.execute("ATTACH DATABASE ? AS h%d" % i, ("file:%s?mode=ro" % p,))
    cols = s.columns(con, s.main)
    sel = ",".join(cols)
    tsi = cols.index(s.ts)
    h = hashlib.sha256()
    n = 0
    try:
        for k in keys:
            seen = {}
            for db in ["main"] + ["h%d" % i for i in range(len(parts))]:
                for r in con.execute("select %s from %s.%s where %s=?" % (sel, db, s.main, s.key),
                                     (k,)):
                    if r[tsi] not in seen:
                        seen[r[tsi]] = r
            for t in sorted(seen, key=lambda x: str(x)):
                h.update(("|".join(map(str, seen[t])) + "\n").encode())
                n += 1
    finally:
        con.close()
    return {"keys": len(keys), "rows": n, "sha": h.hexdigest()}


def phase_post(s: Series):
    st = load_state(s)
    if not st.get("swap"):
        raise Fail("post 는 교체(swap) 후에만 실행한다")
    man = json.loads(s.manifest.read_text(encoding="utf-8"))
    parts = [s.arch / Path(p).name for p in man.get("parts", [])]
    parts = [p for p in parts if p.exists() and p != s.live]
    t0 = time.time()
    keys = st.get("sample_keys") or []
    after = sample_union_hash(s, s.live, parts, keys)
    before = st.get("sample_before") or {}
    same = (before.get("sha") == after.get("sha") and before.get("rows") == after.get("rows"))
    c = ro(s.live)
    live_rows = q1(c, "select count(*) from %s" % s.main)
    c.close()
    part_rows = sum(q1(ro(p), "select count(*) from %s" % s.main) for p in parts)
    # 라이브 상태 테이블에 분할 사실을 남긴다(수집기·대시보드가 읽는다)
    meta_note = None
    try:
        mt = s.cfg.get("meta_table")
        if mt:
            c = sqlite3.connect(str(s.live), timeout=10)
            c.execute("PRAGMA busy_timeout=10000")
            for k, v in (("archive_split_at", now_kst()),
                         ("archive_cutoff_day", str(st["cutoff_day"])),
                         ("archive_parts", str(len(parts))),
                         ("archive_manifest", s.cfg["manifest"])):
                c.execute("INSERT INTO %s(key,value) VALUES(?,?) "
                          "ON CONFLICT(key) DO UPDATE SET value=excluded.value" % mt, (k, v))
            rk = s.cfg.get("meta_rows_key")
            if rk:
                c.execute("INSERT INTO %s(key,value) VALUES(?,?) "
                          "ON CONFLICT(key) DO UPDATE SET value=excluded.value" % mt,
                          (rk, str(live_rows)))
            c.commit()
            c.close()
            meta_note = {"table": mt, "rows_key": s.cfg.get("meta_rows_key")}
    except Exception as e:
        meta_note = {"error": str(e)}
    out = {"at": now_kst(), "live_rows": live_rows, "parts": len(parts),
           "parts_rows_sum": part_rows, "sample_before": before, "sample_after": after,
           "union_sample_equal": same, "meta_note": meta_note, "sec": round(time.time() - t0, 1)}
    st["post_union"] = out
    st["phase"] = "done"
    save_state(s, st)
    log("post union", series=s.code, live_rows=live_rows, parts=len(parts),
        parts_rows_sum=part_rows, union_sample_equal=same, sample_rows=after["rows"],
        sec=out["sec"])
    if not same:
        log("POST UNION MISMATCH", series=s.code, before=before, after=after)
        raise Fail("통합 조회 표본 불변 위반 — rollback 필요 검토")
    return st


# ──────────────────────────────────────────────────────────────── state
def load_state(s: Series):
    if s.st.exists():
        return json.loads(s.st.read_text(encoding="utf-8"))
    raise Fail("state 없음 — preflight 부터 시작하세요")


def save_state(s: Series, st):
    tmp = s.st.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(st, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, s.st)
    if st.get("phase") in ("done", "rolled_back"):
        hist = s.work / "history"
        hist.mkdir(exist_ok=True)
        dst = hist / ("%s_%s_%s.json" % (s.code, st.get("stamp"), st.get("phase")))
        if not dst.exists():
            dst.write_text(json.dumps(st, ensure_ascii=False, indent=1), encoding="utf-8")


def archive_state(s: Series):
    if not s.st.exists():
        return
    try:
        old = json.loads(s.st.read_text(encoding="utf-8"))
    except ValueError:
        return
    if old.get("phase") in ("done", "rolled_back"):
        hist = s.work / "history"
        hist.mkdir(exist_ok=True)
        dst = hist / ("%s_%s_%s.json" % (s.code, old.get("stamp"), old.get("phase")))
        if not dst.exists():
            dst.write_text(json.dumps(old, ensure_ascii=False, indent=1), encoding="utf-8")


def phase_preflight(s: Series, keep_days, threshold, force=False):
    keep_days = int(keep_days or s.cfg["keep_days"])
    archive_state(s)
    st = {"series": s.code, "stamp": datetime.now(KST).strftime("%Y%m%dT%H%M%S"),
          "keep_days": keep_days, "threshold_mib": threshold,
          "started_at": now_kst(), "phase": "init"}
    if not s.live.exists():
        raise Fail("live DB 없음: %s" % s.live)
    mib = size_mib(s.live)
    p = plan(s, keep_days)
    st.update(plan=p, size_mib=mib, over_threshold=mib >= threshold)
    c = ro(s.live)
    st["integrity_before"] = [r[0] for r in c.execute("PRAGMA quick_check")]
    st["live_rows_before"] = q1(c, "select count(*) from %s" % s.main)
    st["journal_mode_before"] = q1(c, "PRAGMA journal_mode")
    st["sample_keys"] = sample_keys(c, s)
    c.close()
    st["sidecars_before"] = s.sidecars()
    try:
        man = json.loads(s.manifest.read_text(encoding="utf-8")) if s.manifest.exists() else {}
        pre_parts = [s.arch / Path(x).name for x in man.get("parts", [])]
        pre_parts = [x for x in pre_parts if x.exists()]
        st["sample_before"] = sample_union_hash(s, s.live, pre_parts, st["sample_keys"])
        st["parts_before"] = len(pre_parts)
    except Exception as e:
        st["sample_before"] = {"error": str(e)}
    st["phase"] = "preflight"
    save_state(s, st)
    log("preflight", series=s.code, mib=mib, threshold=threshold, over=mib >= threshold,
        rows=p["rows"], days=len(p["days"]), keep=p["keep_days"], drop=p["drop_days"],
        est_live_mib=p["est_live_mib"], est_part_mib=p["est_part_mib"],
        integrity=st["integrity_before"][:3], journal=st["journal_mode_before"],
        sidecars=[x["file"] for x in st["sidecars_before"]])
    if not force and mib < threshold:
        log("임계치 미만 — 분할 불필요", series=s.code, note="--force 로 강제 가능")
    if not p["drop_days"]:
        log("아카이브로 넘길 일자가 없음 — 분할 생략", series=s.code, keep=p["keep_days"])
    return st


# ──────────────────────────────────────────────────────────────── runner
def next_phase_of(st):
    ph = (st or {}).get("phase")
    if not st or ph in (None, "init", "skipped", "done", "rolled_back"):
        return "preflight"
    if ph in PHASE_ORDER:
        i = PHASE_ORDER.index(ph) + 1
        return PHASE_ORDER[i] if i < len(PHASE_ORDER) else None
    return None


def run_series(code, phase, apply, force, keep_days, threshold, base):
    s = Series(code, base=base)
    s.acquire_lock()
    try:
        out = {}
        phases = (PHASE_ORDER if phase == "all" else [phase])
        for ph in phases:
            if ph == "preflight":
                st = phase_preflight(s, keep_days, threshold, force=force)
                if not st["over_threshold"] and not force and phase != "plan":
                    out["skipped"] = "below_threshold"
                    return out
            elif ph == "snapshot":
                phase_snapshot(s)
            elif ph == "build":
                phase_build(s)
            elif ph == "verify":
                st = phase_verify(s)
                if not st["checks"].get("core_pass"):
                    out["verify_failed"] = True
                    if phase == "all":
                        return out
            elif ph == "verifykey":
                st = phase_verifykey(s)
                if not st["checks"]["all_pass"]:
                    out["verify_failed"] = True
                    if phase == "all":
                        return out
            elif ph == "swap":
                phase_swap(s, apply=apply)
            elif ph == "post":
                if apply:
                    update_manifest(s, load_state(s))
                    phase_post(s)
        out.update({"ok": True, "series": code})
        if s.st.exists():
            st = load_state(s)
            out.update({k: st.get(k) for k in ("phase", "size_mib", "cutoff_day", "swap",
                                               "post_swap", "post_union", "precutover")})
            if st.get("checks"):
                out["checks_brief"] = {k: st["checks"].get(k) for k in
                                       ("all_pass", "live_rows", "part_rows", "live_bytes",
                                        "part_bytes")}
        return out
    finally:
        s.release_lock()


def run_next_codes(codes, apply, force, keep_days, threshold, base):
    """threshold=None 이면 시리즈별 기본 임계치를 쓴다."""
    done, todo = [], []
    for code in codes:
        thr = threshold if threshold is not None else SERIES[code].get(
            "threshold_mib", DEFAULT_THRESHOLD_MIB)
        s = Series(code, base=base)
        if not s.live.exists():
            todo.append({"series": code, "skipped": "no_live_db"})
            continue
        st = None
        if s.st.exists():
            try:
                st = load_state(s)
            except Exception:
                st = None
        ph = next_phase_of(st)
        # 새 회차 시작 전 **싼 크기 검사**를 먼저 한다 — 임계치 미만이면 plan(전 구간 group by)을
        # 돌리지 않는다. 5개 DB × 4시간마다 도는 예약에서 preflight 만으로 회차 예산을 쓰지 않게.
        if ph == "preflight" and not force and size_mib(s.live) < thr:
            done.append({"series": code, "phase": "preflight", "result": "below_threshold",
                         "mib": size_mib(s.live), "threshold_mib": thr,
                         "note": "cheap_size_check"})
            continue
        if ph == "preflight" and (st or {}).get("phase") == "done":
            if not force and size_mib(s.live) < thr:
                done.append({"series": code, "note": "last_cycle_done, below_threshold",
                             "mib": size_mib(s.live)})
                continue
        if ph is None:
            todo.append({"series": code, "phase": (st or {}).get("phase"), "note": "no_next_phase"})
            continue
        s.acquire_lock()
        try:
            if ph == "preflight":
                st = phase_preflight(s, keep_days, thr, force=force)
                if not st["plan"].get("drop_days"):
                    st["phase"] = "skipped"
                    save_state(s, st)
                    done.append({"series": code, "phase": "preflight", "result": "no_drop_days",
                                 "mib": st["size_mib"]})
                    continue
                if not st["over_threshold"] and not force:
                    st["phase"] = "skipped"
                    save_state(s, st)
                    done.append({"series": code, "phase": "preflight",
                                 "result": "below_threshold", "mib": st["size_mib"]})
                    continue
            elif ph == "snapshot":
                phase_snapshot(s)
            elif ph == "build":
                phase_build(s)
            elif ph == "verify":
                st = phase_verify(s, do_key=False)
                if not st["checks"].get("core_pass"):
                    done.append({"series": code, "phase": "verify", "result": "FAIL"})
                    todo.append({"series": code, "action": "수동 확인·라이브 무변경"})
                    continue
            elif ph == "verifykey":
                st = phase_verifykey(s)
                if not st["checks"]["all_pass"]:
                    done.append({"series": code, "phase": "verifykey", "result": "FAIL"})
                    continue
            elif ph == "swap":
                phase_swap(s, apply=apply)
            elif ph == "post":
                if apply:
                    update_manifest(s, load_state(s))
                    phase_post(s)
                else:
                    st = load_state(s)
                    st["phase"] = "done"
                    save_state(s, st)
        except Fail as e:
            done.append({"series": code, "ran": ph, "result": "FAIL", "error": str(e)[:300]})
            todo.append({"series": code, "retry_phase": ph})
            continue
        finally:
            s.release_lock()
        st = load_state(s) if s.st.exists() else {}
        done.append({"series": code, "ran": ph, "phase_now": st.get("phase"),
                     "mib": (size_mib(s.live) if s.live.exists() else None),
                     "next": next_phase_of(st)})
        if next_phase_of(st):
            todo.append({"series": code, "next_phase": next_phase_of(st)})
    return {"done": done, "remaining": todo}


def plan_codes(codes, keep_days, threshold, base):
    """threshold=None 이면 시리즈별 기본 임계치."""
    rep = []
    for c in codes:
        thr = threshold if threshold is not None else SERIES[c].get(
            "threshold_mib", DEFAULT_THRESHOLD_MIB)
        s = Series(c, base=base)
        if not s.live.exists():
            rep.append({"series": c, "missing": str(s.live)})
            continue
        p = plan(s, keep_days)
        p["threshold_mib"] = thr
        p["over_threshold"] = p["mib"] >= thr
        p["needs_rotate"] = p["over_threshold"]
        rep.append(p)
    return rep


# ──────────────────────────────────────────────────────────────── selftest
def selftest():
    """합성 ob DB 로 7단계 + 불일치 차단까지 확인(라이브 무접촉)."""
    base = ROOT / "research" / "db_rotate_3m" / "selftest_parts"
    if base.exists():
        shutil.rmtree(base)
    state = base / "scheduled-actions" / "⚡-업비트-호가-고빈도-수집" / "state"
    (state / "archive").mkdir(parents=True)
    db = state / "upbit_ob_hf.db"
    c = sqlite3.connect(str(db))
    c.execute("""CREATE TABLE ob_hf (market TEXT NOT NULL, ts INTEGER NOT NULL, ob_ms INTEGER,
                 ask1 REAL, bid1 REAL, ask1_sz REAL, bid1_sz REAL, spread_bp10 INTEGER,
                 ask5_krw INTEGER, bid5_krw INTEGER, imb5_bp INTEGER, imb_all_bp INTEGER,
                 PRIMARY KEY(market, ts)) WITHOUT ROWID""")
    c.execute("""CREATE TABLE snaps (snap_ts INTEGER PRIMARY KEY, n_rows INTEGER, n_miss INTEGER,
                 recv_s REAL, http TEXT, err TEXT)""")
    c.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    c.execute("CREATE INDEX ix_ob_hf_ts ON ob_hf(ts)")
    KSToff = int(datetime(2026, 12, 1, tzinfo=KST).timestamp())
    rows, snaps = [], []
    for d in range(5):
        for sn in range(12):
            ts = KSToff + d * 86400 + 9 * 3600 + sn * 300
            snaps.append((ts, 30, 0, 0.6, "200", None))
            for m in range(30):
                rows.append(("KRW-S%02d" % m, ts, ts * 1000, 100.0 + m, 99.5 + m,
                             1.0 + m / 10, 1.5 + m / 10, 50, 1000, 900, 120, 110))
    c.executemany("insert into ob_hf values (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    c.executemany("insert into snaps values (?,?,?,?,?,?)", snaps)
    c.executemany("insert into meta values (?,?)", [("rows_total", str(len(rows))),
                                                    ("schema_version", "3")])
    c.commit(); c.close()
    (state / "check_heartbeat.log").write_text(
        datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST") + "\tquiet\t40s\tok\n", encoding="utf-8")
    (state.parent / "meta.json").write_text(json.dumps(
        {"next_run_at": (datetime.now(timezone.utc) + timedelta(minutes=3))
         .strftime("%Y-%m-%dT%H:%M:%S.000000Z")}), encoding="utf-8")

    s = Series("ob", base=base)
    res = {}
    s.acquire_lock()
    try:
        phase_preflight(s, 3, 0, force=True)
        phase_snapshot(s)
        phase_build(s)
        st = phase_verify(s)
        res["core_pass"] = st["checks"]["core_pass"]
        st = phase_verifykey(s)
        res["verify_pass"] = st["checks"]["all_pass"]
        res["live_rows"] = st["checks"]["live_rows"]
        res["part_rows"] = st["checks"]["part_rows"]
        res["live_min_day"] = st["checks"]["live_min_day"]
        res["sum_rows"] = res["live_rows"] + res["part_rows"]
        # 불일치 주입 → verify 실패 → swap 금지
        pc = sqlite3.connect(str(Path(st["part"])))
        pc.execute("delete from ob_hf where ts=(select min(ts) from ob_hf)")
        pc.commit(); pc.close()
        st2 = phase_verify(s)
        res["mismatch_detected"] = (not st2["checks"]["core_pass"])
        res["swap_blocked"] = False
        try:
            phase_swap(s, apply=True)
        except Fail as e:
            res["swap_blocked"] = True
            res["swap_blocked_reason"] = str(e)[:120]
        src = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
        res["live_unchanged"] = (src.execute("select count(*) from ob_hf").fetchone()[0]
                                 == len(rows))
        src.close()
        # 불일치를 되돌려 정상 경로(swap→post)까지
        phase_build(s)
        st = phase_verify(s)
        st = phase_verifykey(s)
        phase_swap(s, apply=True)
        update_manifest(s, load_state(s))
        stt = phase_post(s)
        res["swap_done"] = bool(load_state(s).get("swap"))
        res["union_equal"] = bool(stt["post_union"]["union_sample_equal"])
        res["live_after"] = load_state(s)["post_swap"]["live_rows"]
        res["mib_after"] = load_state(s)["post_swap"]["mib"]
        res["parts"] = json.loads(s.manifest.read_text(encoding="utf-8"))["parts"]
    finally:
        s.release_lock()
    res["all_ok"] = all([res["core_pass"], res["verify_pass"], res["mismatch_detected"],
                         res["swap_blocked"], res["live_unchanged"], res["swap_done"],
                         res["union_equal"],
                         res["sum_rows"] == len(rows)])
    # 정리(자체시험 산출물은 남기지 않는다)
    print(json.dumps(res, ensure_ascii=False, indent=1))
    return 0 if res["all_ok"] else 1


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--series", default="all", help="ob|micro|all")
    ap.add_argument("--phase", default="plan", choices=PHASE_ORDER + ["plan", "all"])
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--keep-days", type=int, default=None)
    ap.add_argument("--threshold-mib", type=float, default=None)
    ap.add_argument("--base", default=str(ROOT))
    ap.add_argument("--next", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(argv)
    if a.selftest:
        return selftest()
    codes = list(SERIES) if a.series == "all" else [a.series]
    thr = lambda code: (a.threshold_mib if a.threshold_mib is not None
                        else SERIES[code].get("threshold_mib", DEFAULT_THRESHOLD_MIB))
    if a.phase == "plan":
        print(json.dumps(plan_codes(codes, a.keep_days, thr(codes[0]) if len(codes) == 1
                                    else DEFAULT_THRESHOLD_MIB, a.base),
                         ensure_ascii=False, indent=1))
        return 0
    if a.next:
        out = run_next_codes(codes, a.apply, a.force, a.keep_days,
                             (a.threshold_mib if a.threshold_mib is not None else None), a.base)
        out["nothing_to_do"] = not out["remaining"]
        print(json.dumps(out, ensure_ascii=False, indent=1))
        return 0
    for code in codes:
        try:
            print(json.dumps(run_series(code, a.phase, a.apply, a.force, a.keep_days,
                                        thr(code), a.base), ensure_ascii=False, default=str))
        except Fail as e:
            print(json.dumps({"series": code, "error": str(e)}, ensure_ascii=False))
            if len(codes) == 1:
                return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
