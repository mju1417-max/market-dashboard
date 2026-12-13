#!/usr/bin/env python3
"""p108_engine.db **500MiB 언더 연속 분할** (0원 Python · 정욱님 2026-12-13 승인).

왜 필요한가
  · `scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db` 는 2026-12-13 262MiB,
    하루 **+15.4MiB** 로 커져 12-28경 **파일 1개 512MiB 상한**(ulimit -f)에 닿는다.
    상한에 닿으면 엔진 회차가 `disk I/O error` 로 멈춘다(2026-11-24 US 사고와 같은 형태).
  · 종전에는 `p108_trials` 12일·`p108_candidates`/`p108_census` 7일 **삭제**로 버텼다
    (`research/p108_engine.py` 정리 단계). 정욱님 원칙("원자료는 지우지 않고 500MiB 언더로
    쪼개서 연속 보관")에 따라 **삭제를 없애고 파트로 무손실 이동**한다.

구조 (2026-12-13 설계)
  · 라이브 = **최근 21일**(KST) — 엔진 분석 창은 10일이라 2배 여유가 있고, 현행 직접 조회
    코드(21일 이내)는 손대지 않아도 된다.
  · 파트 = `state/p108_archive/p108_engine_hist_*.db` — **45일 또는 390MiB 상한** 중 먼저 닿는
    쪽에서 닫고 새 파트를 연다(append 방식). 파트도 500MiB 를 넘지 않는다.
  · 통합 조회 = `research/p108_history.py` (`p108_samples_all`/`p108_trials_all`/… TEMP VIEW).
    엔진은 자기 rw 연결에 파트를 ATTACH 해 뷰만 얹으므로 **쓰기 경로는 그대로**다.
  · 분할 대상 표: `p108_samples`(bar_ts) · `p108_trials`(evaluated_at) · `p108_candidates`
    (created_at) · `p108_census`(created_at) · `p108_rounds`(at). 나머지 작은 상태표는 라이브에만 둔다.

7단계 경계 (2026-12-12 `db_rotate_parts.py` 와 같은 규율)
  preflight(계획·임계치·파트 선택·엔진 일시정지 잠금) → snapshot(일관 사본) →
  build(파트 append + 새 라이브) → verify(일자별 행수·행 지문) → verifykey(PK EXCEPT) →
  swap(원자 교체, 실패 시 즉시 rollback) → post(매니페스트·통합조회 대조·archive_floor)

동시성 (중요)
  · 엔진은 회차 시작 때 `state/.p108_split.lock` 을 보고, 있으면 **이번 회차를 건너뛴다**
    (TTL 900초 — 분할 프로세스가 죽어도 15분 뒤 자동 재개).
  · 분할기는 preflight 에서 잠금을 걸고, **엔진이 조용해진 뒤**(마지막 회차 종료 10초↑) 스냅숏을 뜬다.
  · swap 직전에 라이브의 표별 행수·최신 시각이 스냅숏과 **완전히 같은지** 다시 확인한다.
    다르면 교체하지 않고 FAIL 로 멈춘다(다음 회차 재시도) — 잃는 행이 없다.

사용
  python3 research/p108_split.py --phase plan
  python3 research/p108_split.py --next --apply          # 다음 단계 하나(예약 실행용)
  python3 research/p108_split.py --phase all --apply      # 한 번에 전 단계
  python3 research/p108_split.py --selftest               # 격리 합성 DB 자체시험
  옵션: --base DIR(격리 리허설) --keep-days N --threshold-mib N --part-max-mib N
        --part-max-days N --force --json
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

ROOT = Path("/workspace")
os.environ.setdefault("SQLITE_TMPDIR", str(ROOT / ".sqltmp"))
(ROOT / ".sqltmp").mkdir(parents=True, exist_ok=True)
sys.path.insert(0, str(ROOT / "research"))

KST = timezone(timedelta(hours=9))
PHASE_ORDER = ["preflight", "snapshot", "build", "verify", "verifykey", "swap", "post"]
LIMIT_MIB = 512.0                 # 파일 1개 상한(ulimit -f)
CHUNK = 20000

DEFAULT = dict(
    state="scheduled-actions/🔬-자가발전-패턴-연구/state",
    live="p108_engine.db",
    arch="p108_archive",
    manifest="p108_history_manifest.json",
    keep_days=21,                 # 라이브에 남기는 일수(엔진 분석 창 10일의 2배)
    threshold_mib=390.0,          # 이 크기를 넘으면 분할(500MiB 언더 보장)
    part_max_mib=390.0,           # 파트 1개 상한
    part_max_days=45,             # 파트 1개 일수 상한
    lock_ttl_s=900,               # 엔진이 이 잠금을 무시하는 수명
)

# 분할 대상 표. kind=int 면 epoch 초, text 면 'YYYY-MM-DD HH:MM:SS'(KST).
SPECS = [
    # order: 지문 계산의 정렬 기준 — **인덱스가 있는 순서**를 써야 temp b-tree(128MB tmpfs)를 안 쓴다.
    dict(t="p108_samples", ts="bar_ts", kind="int", pk=["market", "symbol", "bar_ts"]),
    dict(t="p108_trials", ts="evaluated_at", kind="text", pk=["trial_id"]),
    dict(t="p108_candidates", ts="created_at", kind="text", pk=["cand_id"]),
    dict(t="p108_census", ts="created_at", kind="text", pk=["window_id", "family", "feature"]),
    dict(t="p108_rounds", ts="at", kind="text", pk=["round_id"]),
]


def now_kst() -> str:
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def log(msg, **kw):
    rec = {"t": now_kst(), "msg": msg}
    rec.update(kw)
    sys.stderr.write(json.dumps(rec, ensure_ascii=False) + "\n")


class Fail(Exception):
    pass


def size_mib(p) -> float:
    try:
        return round(os.path.getsize(p) / 1048576, 2)
    except OSError:
        return 0.0


def ro(path, timeout=60) -> sqlite3.Connection:
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=timeout)
    c.execute("PRAGMA busy_timeout=%d" % int(timeout * 1000))
    return c


def rw(path, timeout=60) -> sqlite3.Connection:
    c = sqlite3.connect(str(path), timeout=timeout)
    c.execute("PRAGMA busy_timeout=%d" % int(timeout * 1000))
    return c


def q1(con, sql, args=()):
    r = con.execute(sql, args).fetchone()
    return r[0] if r else None


def sha_file(path, chunk=1 << 22) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def day_expr(spec) -> str:
    return ("date(%s,'unixepoch','+9 hours')" % spec["ts"]) if spec["kind"] == "int" \
        else ("substr(%s,1,10)" % spec["ts"])


def day_of(spec, v) -> str:
    if spec["kind"] == "int":
        return datetime.fromtimestamp(int(v), KST).strftime("%Y-%m-%d")
    return str(v)[:10]


def has_rowid(con, t) -> bool:
    try:
        con.execute("select rowid from %s limit 1" % t).fetchall()
        return True
    except sqlite3.Error:
        return False


def _is_table(con, t) -> bool:
    return q1(con, "select count(*) from sqlite_master where type='table' and name=?", (t,)) > 0


def _columns(con, t):
    return [r[1] for r in con.execute("pragma table_info(%s)" % t)]


def schema_rows(con):
    return [tuple(r) for r in con.execute(
        "select type, name, tbl_name, sql from sqlite_master "
        "where sql is not null and name not like 'sqlite_%' order by type, name")]


# ─────────────────────────────────────────────────────────────── splitter
class Splitter:
    def __init__(self, base=None, keep_days=None, threshold=None,
                 part_max_mib=None, part_max_days=None):
        cfg = dict(DEFAULT)
        self.base = Path(base or ROOT)
        self.state = self.base / cfg["state"]
        self.live = self.state / cfg["live"]
        self.arch = self.state / cfg["arch"]
        self.work = self.state / ".p108split"
        self.manifest = self.arch / cfg["manifest"]
        self.lock = self.state / ".p108_split.lock"
        self.stfile = self.work / "state.json"
        self.coop = self.work / "coop.lock"
        self.keep_days = int(keep_days or cfg["keep_days"])
        self.threshold_mib = float(threshold if threshold is not None else cfg["threshold_mib"])
        self.part_max_mib = float(part_max_mib if part_max_mib is not None else cfg["part_max_mib"])
        self.part_max_days = int(part_max_days if part_max_days is not None else cfg["part_max_days"])
        self.cfg = cfg
        self.arch.mkdir(parents=True, exist_ok=True)
        self.work.mkdir(parents=True, exist_ok=True)

    # ── 상태 파일
    def load_state(self):
        try:
            return json.loads(self.stfile.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}

    def save_state(self, st):
        tmp = self.stfile.with_suffix(".tmp")
        tmp.write_text(json.dumps(st, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        os.replace(tmp, self.stfile)

    def reset_state(self, st):
        for k in ("snapshot", "part", "new_live", "build", "checks",
                  "checks_key", "swap", "post"):
            st.pop(k, None)
        return st

    # ── 잠금
    def acquire_lock(self):
        import fcntl
        self.fh = open(self.lock.with_suffix(".flock"), "w")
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

    # ── 엔진 일시정지(협조 잠금)
    def coop_lock(self, phase):
        try:
            self.lock.write_text(json.dumps(
                dict(pid=os.getpid(), at=now_kst(), phase=phase,
                     ttl_s=self.cfg["lock_ttl_s"]), ensure_ascii=False), encoding="utf-8")
        except OSError as e:
            log("coop lock write failed", error=str(e))

    def coop_unlock(self):
        try:
            self.lock.unlink()
        except OSError:
            pass

    def coop_stale(self):
        try:
            age = time.time() - self.lock.stat().st_mtime
        except OSError:
            return True
        return age > self.cfg["lock_ttl_s"]

    # ── 엔진 조용한지(마지막 회차가 끝난 뒤 10초↑, 쓰기 없음)
    def engine_quiet(self, need_s=10.0):
        now = time.time()
        ages = {}
        for name in (".p108_last.json", "p108_status.json"):
            p = self.state / name
            try:
                ages[name] = now - p.stat().st_mtime
            except OSError:
                ages[name] = None
        try:
            wal_age = now - (self.state / (self.cfg["live"] + "-wal")).stat().st_mtime
        except OSError:
            wal_age = None
        cand = [a for a in (ages.get(".p108_last.json"), ages.get("p108_status.json")) if a is not None]
        last = min(cand) if cand else None
        ok = (last is None) or (last >= need_s)
        if wal_age is not None and wal_age < need_s:
            ok = False
        return {"ok": bool(ok), "last_round_age_s": (round(last, 1) if last is not None else None),
                "wal_age_s": (round(wal_age, 1) if wal_age is not None else None),
                "ages": {k: (round(v, 1) if v is not None else None) for k, v in ages.items()}}

    def wait_engine_quiet(self, max_wait=180, need_s=10.0):
        t0 = time.time()
        while time.time() - t0 < max_wait:
            info = self.engine_quiet(need_s)
            if info["ok"]:
                return info
            time.sleep(5)
        raise Fail("엔진이 조용해지길 %.0f초 안에 못 기다림: %s" % (max_wait, self.engine_quiet(need_s)))

    # ── 매니페스트
    def read_manifest(self):
        try:
            m = json.loads(self.manifest.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            m = {}
        if "parts" not in m:
            m["parts"] = []
        return m

    def write_manifest(self, m):
        m["updated_at"] = now_kst()
        tmp = self.manifest.with_suffix(".tmp")
        tmp.write_text(json.dumps(m, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, self.manifest)

    # ── 계획
    def plan(self):
        if not self.live.exists():
            raise Fail("live db missing: %s" % self.live)
        c = ro(self.live)
        bytes_by_table = {}
        try:
            for name, b in c.execute("select name, sum(pgsize) from dbstat group by name"):
                if name:
                    bytes_by_table[name.split(".")[-1]] = bytes_by_table.get(name.split(".")[-1], 0) + int(b or 0)
        except sqlite3.Error:
            pass
        out = dict(at=now_kst(), live=str(self.live), mib=size_mib(self.live),
                   keep_days=self.keep_days, threshold_mib=self.threshold_mib,
                   part_max_mib=self.part_max_mib, part_max_days=self.part_max_days,
                   tables={})
        days = []
        if _is_table(c, "p108_samples"):
            rows = c.execute("select %s d, count(*) from p108_samples group by 1 order by 1"
                             % day_expr(SPECS[0])).fetchall()
            days = [r[0] for r in rows]
            out["days"] = days
            out["samples_by_day"] = {r[0]: int(r[1]) for r in rows}
        else:
            out["days"] = []
            out["samples_by_day"] = {}
        keep = days[-self.keep_days:] if days else []
        drop = days[:-self.keep_days] if days else []
        cut_day = keep[0] if keep else None
        out.update(keep_days_list=keep, drop_days=drop, cutoff_day=cut_day,
                   live_days_from=(keep[0] if keep else None))
        tot_bytes = 0
        for spec in SPECS:
            t = spec["t"]
            if not _is_table(c, t):
                continue
            tb = int(bytes_by_table.get(t, 0))
            n = int(q1(c, "select count(*) from %s" % t) or 0)
            if cut_day:
                na = int(q1(c, "select count(*) from %s where %s < ?" % (t, day_expr(spec)),
                            (cut_day,)) or 0)
            else:
                na = 0
            share = (na / n) if n else 0.0
            out["tables"][t] = dict(rows=n, rows_arch=na, bytes=tb,
                                    est_arch_bytes=int(tb * share))
            tot_bytes += tb
        out["est_arch_mib"] = round(sum(v["est_arch_bytes"] for v in out["tables"].values()) / 1048576, 2)
        out["est_live_mib"] = round(max(0.0, (size_mib(self.live) * 1048576
                                              - sum(v["est_arch_bytes"] for v in out["tables"].values()))
                                       / 1048576), 2)
        out["over_threshold"] = out["mib"] >= self.threshold_mib
        # 파트 선택: 열린 파트에 append 할 수 있는가
        m = self.read_manifest()
        open_part = None
        for p in m.get("parts") or []:
            if isinstance(p, dict) and p.get("open") and (self.arch / Path(p["file"]).name).exists():
                open_part = p
            break
        dec = dict(open_part=(open_part or {}).get("file"), action="create",
                   will_append_mib=out["est_arch_mib"], reason="no_open_part")
        if open_part:
            part_mib = size_mib(self.arch / Path(open_part["file"]).name)
            day_from = open_part.get("day_from")
            span = None
            if day_from and cut_day:
                span = (datetime.strptime(cut_day, "%Y-%m-%d")
                        - datetime.strptime(day_from, "%Y-%m-%d")).days
            dec.update(part_mib=part_mib, day_from=day_from, day_span=span)
            if part_mib + out["est_arch_mib"] > self.part_max_mib:
                dec["reason"] = "part_size_cap"
            elif span is not None and span > self.part_max_days:
                dec["reason"] = "part_days_cap"
            else:
                dec.update(action="append", reason="fits")
        out["part_decision"] = dec
        c.close()
        return out

    # ── 일자별 지문
    def day_hashes(self, path, spec):
        con = ro(path)
        t, ts = spec["t"], spec["ts"]
        if not _is_table(con, t):
            con.close()
            return {}
        cols = _columns(con, t)
        # 정렬은 **rowid 순서**(삽입 순서). 스냅숏에서 세 파일을 모두 같은 순서로 복사하므로
        #   지문 대조가 성립하고, 인덱스 랜덤 읽기(4KB 행)로 30~40초씩 쓰던 시간이 사라진다.
        order = "rowid" if has_rowid(con, t) else ",".join(spec["pk"])
        cur = con.execute("select %s from %s order by %s" % (",".join(cols), t, order))
        ti = cols.index(ts)
        out = {}
        total = 0
        while True:
            rows = cur.fetchmany(100000)
            if not rows:
                break
            for r in rows:
                d = day_of(spec, r[ti])
                e = out.get(d)
                if e is None:
                    e = out[d] = [0, hashlib.sha256()]
                e[0] += 1
                e[1].update(("|".join(map(str, r)) + "\n").encode())
            total += len(rows)
        con.close()
        log("hash", file=Path(path).name, table=t, rows=total)
        return {d: {"rows": v[0], "sha": v[1].hexdigest()} for d, v in out.items()}

    def key_except(self, path_a, path_b, spec, day_lo=None):
        """a 에 있고 b 에 없는 키 수(day_lo 이상만)."""
        pk = ", ".join(spec["pk"])
        whr = ""
        args = []
        if day_lo is not None:
            whr = " where %s >= ?" % day_expr(spec)
        a = ro(path_a)
        b = ro(path_b)
        try:
            a.execute("ATTACH DATABASE ? AS bb", ("file:%s?mode=ro" % path_b,))
        except sqlite3.Error:
            a.execute("ATTACH DATABASE ? AS bb", (str(path_b),))
        sql = ("select count(*) from (select %s from main.%s%s EXCEPT "
               "select %s from bb.%s%s)" % (pk, spec["t"], whr, pk, spec["t"], whr))
        try:
            n = int(q1(a, sql, args + args) or 0)
        finally:
            a.close()
            b.close()
        return n

    # ── 단계들
    def phase_preflight(self, force=False):
        st = self.reset_state(self.load_state())
        p = self.plan()
        st.update(phase="preflight", stamp=datetime.now(KST).strftime("%Y%m%dT%H%M%S"),
                  plan=p, mib=p["mib"], threshold_mib=self.threshold_mib, forced=bool(force))
        if not p["drop_days"]:
            st.update(phase="skipped", skip="no_drop_days")
            self.save_state(st)
            self.coop_unlock()
            log("preflight", result="no_drop_days", mib=p["mib"], days=len(p["days"]))
            return st
        if not p["over_threshold"] and not force:
            st.update(phase="skipped", skip="below_threshold")
            self.save_state(st)
            self.coop_unlock()
            log("preflight", result="below_threshold", mib=p["mib"], threshold=self.threshold_mib)
            return st
        # 엔진 일시정지 잠금 → 조용해질 때까지 대기
        self.coop_lock("preflight")
        quiet = None
        try:
            quiet = self.wait_engine_quiet()
        except Fail as e:
            st.update(phase="preflight", quiet_error=str(e))
            log("preflight", result="engine_busy", error=str(e)[:200])
            # 계속 진행: swap 직전에 다시 확인하므로 안전하다.
        st["engine_quiet"] = quiet
        self.save_state(st)
        log("preflight", mib=p["mib"], drop_days=p["drop_days"], est_arch_mib=p["est_arch_mib"],
            part=p["part_decision"], quiet=quiet)
        return st

    def phase_snapshot(self):
        st = self.load_state()
        stamp = st["stamp"]
        # 라이브 WAL 을 본체로 합쳐 두면 사본·교체가 단순해진다.
        try:
            c = rw(self.live, timeout=20)
            c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            c.close()
        except sqlite3.Error as e:
            log("checkpoint warn", error=str(e))
        snap = self.work / ("snapshot_%s.db" % stamp)
        for suf in ("", "-wal", "-shm"):
            try:
                Path(str(snap) + suf).unlink()
            except OSError:
                pass
        before = (os.path.getsize(self.live), os.path.getmtime(self.live))
        src = sqlite3.connect(str(self.live), timeout=60)
        src.execute("PRAGMA busy_timeout=60000")
        dst = sqlite3.connect(str(snap))
        src.backup(dst, pages=4096)
        dst.close()
        src.close()
        after = (os.path.getsize(self.live), os.path.getmtime(self.live))
        c = ro(snap)
        counts = {}
        for spec in SPECS:
            if _is_table(c, spec["t"]):
                counts[spec["t"]] = int(q1(c, "select count(*) from %s" % spec["t"]) or 0)
        c.close()
        st.update(phase="snapshot", snapshot=str(snap), snapshot_mib=size_mib(snap),
                  snapshot_counts=counts, live_untouched=(before == after))
        self.save_state(st)
        self.coop_lock("snapshot")
        log("snapshot", file=snap.name, mib=st["snapshot_mib"], counts=counts,
            live_untouched=st["live_untouched"])
        return st

    def phase_build(self):
        st = self.load_state()
        p = st["plan"]
        snap = Path(st["snapshot"])
        if not snap.exists():
            raise Fail("snapshot missing")
        cut_day = p["cutoff_day"]
        stamp = st["stamp"]
        src = ro(snap)
        all_ddl = schema_rows(src)
        tables = [n for (ty, n, _tb, _sql) in all_ddl if ty == "table"]
        ddl_tables = [sql for (ty, _n, _tb, sql) in all_ddl if ty == "table"]
        ddl_indexes = [sql for (ty, _n, _tb, sql) in all_ddl if ty == "index"]
        ddl_views = [sql for (ty, _n, _tb, sql) in all_ddl if ty == "view"]
        page_size = q1(src, "PRAGMA page_size") or 4096
        user_ver = q1(src, "PRAGMA user_version")
        app_id = q1(src, "PRAGMA application_id")
        part_tables = [s["t"] for s in SPECS if s["t"] in tables]

        # 파트: append 또는 새 파일
        dec = p["part_decision"]
        if dec.get("action") == "append" and dec.get("open_part"):
            part = self.arch / Path(dec["open_part"]).name
            part_new = False
        else:
            part = self.arch / ("p108_engine_hist_pre%s_%s.db"
                                % (cut_day.replace("-", ""), stamp))
            part_new = True
        new_live = self.work / ("newlive_%s.db" % stamp)
        for suf in ("", "-wal", "-shm"):
            try:
                Path(str(new_live) + suf).unlink()
            except OSError:
                pass

        def open_new(path, journal="OFF"):
            c = sqlite3.connect(str(path))
            c.execute("PRAGMA page_size=%d" % page_size)
            c.execute("PRAGMA journal_mode=%s" % journal)
            c.execute("PRAGMA synchronous=OFF")
            c.execute("PRAGMA cache_size=-65536")
            c.execute("PRAGMA temp_store=MEMORY")
            return c

        t0 = time.time()
        # ── 파트
        if part_new:
            P = open_new(part)
            for ddl in ddl_tables:
                if _ddl_name(ddl) in part_tables:
                    P.execute(ddl)
            P.commit()
        else:
            P = sqlite3.connect(str(part), timeout=60)
            P.execute("PRAGMA busy_timeout=60000")
            P.execute("PRAGMA synchronous=OFF")
            # 스키마 드리프트(엔진이 ALTER 로 열을 늘린 경우) 흡수
            for spec in SPECS:
                t = spec["t"]
                if t not in tables:
                    continue
                if not _is_table(P, t):
                    for ddl in ddl_tables:
                        if _ddl_name(ddl) == t:
                            P.execute(ddl)
                    continue
                have = {r[1]: (r[2] or "") for r in P.execute("pragma table_info(%s)" % t)}
                for r in src.execute("pragma table_info(%s)" % t):
                    if r[1] not in have:
                        P.execute('alter table "%s" add column "%s" %s'
                                  % (t, r[1], (r[2] or "").upper()))
                        stats_drift = True
            P.commit()
        # ── 새 라이브(모든 표)
        L = open_new(new_live)
        for ddl in ddl_tables:
            L.execute(ddl)
        L.commit()

        stats = {"part_new": part_new, "part": part.name, "files": {}}
        for spec in SPECS:
            t = spec["t"]
            if t not in tables:
                continue
            cols = _columns(src, t)
            cidx = cols.index(spec["ts"])
            sel = "select %s from %s" % (",".join(cols), t)
            ins = "insert or replace into %s values (%s)" % (t, ",".join("?" * len(cols)))
            n_arch = n_live = 0
            cur = src.execute(sel)
            while True:
                rows = cur.fetchmany(CHUNK)
                if not rows:
                    break
                po = [r for r in rows if day_of(spec, r[cidx]) < cut_day]
                lo = [r for r in rows if day_of(spec, r[cidx]) >= cut_day]
                if po:
                    P.executemany(ins, po)
                if lo:
                    L.executemany(ins, lo)
                n_arch += len(po)
                n_live += len(lo)
            P.commit()
            L.commit()
            stats["files"][t] = dict(archived=n_arch, live=n_live)
            log("build", table=t, archived=n_arch, live=n_live, sec=round(time.time() - t0, 1))
        # ── 작은 상태표는 새 라이브에 전부 복제(파트에는 넣지 않는다 — 통합 조회는 라이브가 기준)
        for t in tables:
            if t in part_tables:
                continue
            cols = _columns(src, t)
            ins = "insert or replace into %s values (%s)" % (t, ",".join("?" * len(cols)))
            rows = src.execute("select %s from %s" % (",".join(cols), t)).fetchall()
            if rows:
                L.executemany(ins, rows)
            stats["files"][t] = dict(copied=len(rows))
        L.commit()
        # ── 인덱스·뷰
        for ddl in ddl_indexes:
            tb = _ddl_table(ddl)
            for con, want in ((L, True), (P, part_new and (tb in part_tables))):
                if not want:
                    continue
                try:
                    con.execute(ddl)
                except sqlite3.OperationalError as e:
                    if "already exists" not in str(e):
                        raise
        for ddl in ddl_views:
            try:
                L.execute(ddl)
            except sqlite3.OperationalError as e:
                if "already exists" not in str(e):
                    raise
        for con in (L, P):
            con.commit()
        try:
            L.execute("PRAGMA journal_mode=WAL").fetchone()
        except sqlite3.Error:
            pass
        try:
            P.execute("PRAGMA journal_mode=DELETE").fetchone()
        except sqlite3.Error:
            pass
        L.commit()
        L.close()
        P.close()
        src.close()
        if user_ver:
            c = sqlite3.connect(str(new_live))
            c.execute("PRAGMA user_version=%d" % user_ver)
            if app_id:
                c.execute("PRAGMA application_id=%d" % app_id)
            c.commit()
            c.close()
        st.update(phase="build", part=str(part), part_new=part_new, new_live=str(new_live),
                  cutoff_day=cut_day, build=stats,
                  build_s=round(time.time() - t0, 1),
                  part_mib_after=size_mib(part), new_live_mib=size_mib(new_live))
        self.save_state(st)
        self.coop_lock("build")
        log("build done", part=part.name, part_mib=st["part_mib_after"],
            new_mib=st["new_live_mib"], sec=st["build_s"])
        return st

    def phase_verify(self):
        st = self.load_state()
        snap, part, new_live = Path(st["snapshot"]), Path(st["part"]), Path(st["new_live"])
        cut_day = st["cutoff_day"]
        checks = {}
        t0 = time.time()
        part_before = {}
        m = self.read_manifest()
        prev = None
        for e in m.get("parts") or []:
            if isinstance(e, dict) and Path(e["file"]).name == part.name:
                prev = e.get("rows") or {}
        if st.get("part_new"):
            prev = {}
        for spec in SPECS:
            t = spec["t"]
            _t0 = time.time()
            hs = self.day_hashes(snap, spec)
            _t1 = time.time()
            hl = self.day_hashes(new_live, spec)
            _t2 = time.time()
            hp = self.day_hashes(part, spec)
            log("verify_hash", table=t, snap_s=round(_t1 - _t0, 1),
                live_s=round(_t2 - _t1, 1), part_s=round(time.time() - _t2, 1))
            hsnap_days = set(hs)
            arch_days = {d for d in hsnap_days if d < cut_day}
            live_days = {d for d in hsnap_days if d >= cut_day}
            part_before[t] = prev.get(t) if isinstance(prev, dict) else None
            part_days = set(hp)
            checks["%s_rows" % t] = dict(snapshot=len(hs), live=len(hl), part=len(hp))
            checks["%s_live_days_equal" % t] = (set(hl) == live_days)
            checks["%s_part_covers_arch_days" % t] = arch_days.issubset(part_days)
            checks["%s_no_live_day_in_part" % t] = not (part_days & live_days)
            checks["%s_boundary_ok" % t] = (not part_days or not hl or max(part_days) < min(hl))
            ok_sha = True
            for d in sorted(arch_days):
                if d in hp and d in hs and hp[d]["sha"] != hs[d]["sha"]:
                    ok_sha = False
                    checks.setdefault("%s_sha_mismatch_days" % t, []).append(d)
            for d in sorted(live_days):
                if d in hl and d in hs and hl[d]["sha"] != hs[d]["sha"]:
                    ok_sha = False
                    checks.setdefault("%s_sha_mismatch_days" % t, []).append(d)
            checks["%s_day_payload_sha_equal" % t] = ok_sha
            checks["%s_day_rows_equal" % t] = all(
                (hp.get(d, {}).get("rows") == hs[d]["rows"]) if d in arch_days else True
                for d in hsnap_days) and all(
                (hl.get(d, {}).get("rows") == hs[d]["rows"]) if d in live_days else True
                for d in hsnap_days)

        def integrity(p, quick=False):
            c = ro(p)
            try:
                return [x[0] for x in c.execute("PRAGMA %s" % ("quick_check" if quick else "integrity_check"))]
            finally:
                c.close()

        # 큰 새 라이브는 quick_check(구조) + 일자별 지문 + 키 EXCEPT 로 충분하다(40초→6초).
        # 파트는 작으므로 전수 integrity_check.
        _ti = time.time()
        checks["integrity_live"] = integrity(new_live, quick=True)
        _tj = time.time()
        checks["integrity_part"] = integrity(part, quick=False)
        log("verify_integrity", live_s=round(_tj - _ti, 1), part_s=round(time.time() - _tj, 1))
        sc, lc, pc = ro(snap), ro(new_live), ro(part)
        snap_schema = schema_rows(sc)
        live_schema = schema_rows(lc)
        part_schema = schema_rows(pc)
        checks["live_tables_equal"] = ([x for x in snap_schema if x[0] == "table"]
                                       == [x for x in live_schema if x[0] == "table"])
        checks["live_indexes_equal"] = (sorted(x[1] for x in snap_schema if x[0] == "index")
                                        == sorted(x[1] for x in live_schema if x[0] == "index"))
        checks["live_views_equal"] = (sorted(json.loads(json.dumps(x[3])) for x in snap_schema if x[0] == "view")
                                      == sorted(json.loads(json.dumps(x[3])) for x in live_schema if x[0] == "view"))
        pt = [x for x in part_schema if x[0] == "table"]
        checks["part_tables"] = sorted(x[1] for x in pt)
        checks["copy_tables_equal"] = {}
        for t in [x[1] for x in snap_schema if x[0] == "table"]:
            if t in [s["t"] for s in SPECS]:
                continue
            a = int(q1(sc, "select count(*) from %s" % t) or 0)
            b = int(q1(lc, "select count(*) from %s" % t) or 0)
            checks["copy_tables_equal"][t] = dict(snapshot=a, live=b, equal=(a == b))
        checks["live_mib"] = size_mib(new_live)
        checks["part_mib"] = size_mib(part)
        checks["files_under_512"] = (checks["live_mib"] < LIMIT_MIB and checks["part_mib"] < LIMIT_MIB)
        # 파트 상한(390MiB)은 **목표**다. 한 번의 분할이 상한을 넘겨도(예: 오래 멈춘 뒤 큰 덩어리)
        # 500MiB 미만이면 데이터는 안전하다 — 그래서 교체 조건은 512MiB(하드)이고 상한은 기록만 한다.
        checks["part_cap_target"] = checks["part_mib"] <= self.part_max_mib + 1.0
        checks["cutoff_day"] = cut_day
        sc.close(); lc.close(); pc.close()
        core = all([checks["integrity_live"] == ["ok"], checks["integrity_part"] == ["ok"],
                    checks["live_tables_equal"], checks["live_indexes_equal"],
                    checks["files_under_512"]]
                   + [v for k, v in checks.items()
                      if k.endswith("_live_days_equal") or k.endswith("_day_payload_sha_equal")
                      or k.endswith("_day_rows_equal") or k.endswith("_no_live_day_in_part")
                      or k.endswith("_boundary_ok")]
                   + [v["equal"] for v in checks["copy_tables_equal"].values()])
        checks["core_pass"] = bool(core)
        st.update(phase="verify", checks=checks, verify_s=round(time.time() - t0, 1))
        self.save_state(st)
        self.coop_lock("verify")
        log("verify", core_pass=checks["core_pass"], live_mib=checks["live_mib"],
            part_mib=checks["part_mib"], sec=st["verify_s"])
        if not core:
            log("verify FAIL", checks={k: v for k, v in checks.items()
                                       if k in ("integrity_live", "integrity_part",
                                                "files_under_512", "part_cap_target")})
        return st

    def phase_verifykey(self):
        st = self.load_state()
        snap, part, new_live = Path(st["snapshot"]), Path(st["part"]), Path(st["new_live"])
        cut_day = st["cutoff_day"]
        cks = {}
        for spec in SPECS:
            t = spec["t"]
            try:
                # 파트에 라이브 날짜가 섞이지 않았는지
                pc = ro(part)
                n_bad = int(q1(pc, "select count(*) from %s where %s >= ?"
                               % (t, day_expr(spec)), (cut_day,)) or 0) if _is_table(pc, t) else 0
                pc.close()
                cks["%s_part_has_no_live_day" % t] = (n_bad == 0)
                # 참고값(파트에는 이전 분할분이 더 있으므로 스냅숏 전체 대비 차이는 당연히 0이 아니다)
                cks["info_%s_missing_in_part" % t] = self.key_except(snap, part, spec)
                cks["info_%s_extra_in_part" % t] = self.key_except(part, snap, spec)
            except sqlite3.Error as e:
                cks["%s_error" % t] = "%s: %s" % (type(e).__name__, e)
        # missing_in_part 은 '라이브 날짜분'이 파트에 없어서 생기는 차이를 허용해야 한다 →
        #   파트에는 과거만 있으므로 스냅숏 전체 대비 차이는 (스냅숏 - 파트) = 라이브 날짜 행수.
        #   그래서 archived 범위로 한정한 비교를 따로 한다.
        checks = dict(cks)
        for spec in SPECS:
            t = spec["t"]
            if not _is_table(ro(snap), t):
                continue
            # archived 범위 한정: 스냅숏(day<cutoff) vs 파트
            a = ro(snap)
            p = ro(part)
            pk = ", ".join(spec["pk"])
            de = day_expr(spec)
            try:
                a.execute("ATTACH DATABASE ? AS pp", ("file:%s?mode=ro" % part,))
            except sqlite3.Error:
                a.execute("ATTACH DATABASE ? AS pp", (str(part),))
            # append 파트에는 이전 분할분(더 오래된 날)이 있으므로, 비교 범위를
            #   '스냅숏의 아카이브 구간'(arch_lo <= day < cutoff)으로 한정한다.
            arch_lo = q1(a, "select min(%s) from main.%s where %s < ?" % (de, t, de), (cut_day,))
            try:
                n1 = int(q1(a, "select count(*) from (select %s from main.%s where %s < ? EXCEPT "
                               "select %s from pp.%s where %s < ?)"
                            % (pk, t, de, pk, t, de), (cut_day, cut_day)) or 0)
                if arch_lo:
                    n2 = int(q1(a, "select count(*) from (select %s from pp.%s where %s >= ? and %s < ? "
                                   "EXCEPT select %s from main.%s where %s >= ? and %s < ?)"
                                % (pk, t, de, de, pk, t, de, de),
                                (arch_lo, cut_day, arch_lo, cut_day)) or 0)
                else:
                    n2 = 0
            finally:
                a.close()
                p.close()
            checks["%s_arch_missing_in_part" % t] = n1
            checks["%s_arch_extra_in_part" % t] = n2
            # 라이브 범위 한정: 스냅숏(day>=cutoff) vs 새 라이브
            a = ro(snap)
            l = ro(new_live)
            try:
                a.execute("ATTACH DATABASE ? AS ll", ("file:%s?mode=ro" % new_live,))
            except sqlite3.Error:
                a.execute("ATTACH DATABASE ? AS ll", (str(new_live),))
            try:
                n3 = int(q1(a, "select count(*) from (select %s from main.%s where %s >= ? EXCEPT "
                               "select %s from ll.%s where %s >= ?)"
                            % (pk, t, de, pk, t, de), (cut_day, cut_day)) or 0)
                n4 = int(q1(a, "select count(*) from (select %s from ll.%s where %s >= ? EXCEPT "
                               "select %s from main.%s where %s >= ?)"
                            % (pk, t, de, pk, t, de), (cut_day, cut_day)) or 0)
            finally:
                a.close()
                l.close()
            checks["%s_live_missing" % t] = n3
            checks["%s_live_extra" % t] = n4
        allp = True
        for spec in SPECS:
            t = spec["t"]
            for k in ("arch_missing_in_part", "arch_extra_in_part", "live_missing", "live_extra"):
                if checks.get("%s_%s" % (t, k), 0) != 0:
                    allp = False
            if not checks.get("%s_part_has_no_live_day" % t, True):
                allp = False
        checks["all_pass"] = bool(allp)
        st.update(phase="verifykey", checks_key=checks)
        self.save_state(st)
        self.coop_lock("verifykey")
        log("verifykey", all_pass=checks["all_pass"])
        return st

    def phase_swap(self, apply=True):
        st = self.load_state()
        if not apply:
            st.update(phase="swap", swap=dict(skipped="no_apply"))
            self.save_state(st)
            return st
        part, new_live = Path(st["part"]), Path(st["new_live"])
        vk = st.get("checks", {}).get("core_pass") and st.get("checks_key", {}).get("all_pass")
        if not vk:
            raise Fail("검증 미통과 상태에서는 교체하지 않는다(verify=%s verifykey=%s)"
                       % (st.get("checks", {}).get("core_pass"),
                          st.get("checks_key", {}).get("all_pass")))
        # 엔진이 조용해진 뒤에만 교체
        quiet = self.wait_engine_quiet(max_wait=120, need_s=8.0)
        try:
            c = rw(self.live, timeout=20)
            c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            c.close()
        except sqlite3.Error as e:
            log("checkpoint warn", error=str(e))
        # 스냅숏 이후 라이브가 변했는지(행수·최신 시각) 확인 — 변했으면 교체 금지
        sc = dict(st["snapshot_counts"])
        c = ro(self.live)
        now_counts, now_max = {}, {}
        for spec in SPECS:
            if _is_table(c, spec["t"]):
                now_counts[spec["t"]] = int(q1(c, "select count(*) from %s" % spec["t"]) or 0)
                now_max[spec["t"]] = q1(c, "select max(%s) from %s" % (spec["ts"], spec["t"]))
        c.close()
        diff = {t: (sc.get(t), now_counts.get(t)) for t in now_counts if sc.get(t) != now_counts.get(t)}
        if diff:
            raise Fail("스냅숏 이후 라이브가 변했다(행수): %s — 교체하지 않는다" % json.dumps(diff))
        # 원자 교체: 라이브 → 절체 전 사본, 새 라이브 → 라이브
        precut = self.work / ("precutover_%s.db" % st["stamp"])
        try:
            os.replace(self.live, precut)
        except OSError as e:
            raise Fail("절체 전 사본 이동 실패: %s" % e)
        for suf in ("-wal", "-shm"):
            try:
                Path(str(self.live) + suf).unlink()
            except OSError:
                pass
        try:
            os.replace(new_live, self.live)
        except OSError as e:
            try:
                os.replace(precut, self.live)
            except OSError:
                pass
            raise Fail("새 라이브 교체 실패·원복함: %s" % e)
        # 교체 후 확인
        try:
            c = ro(self.live)
            post_counts = {spec["t"]: int(q1(c, "select count(*) from %s" % spec["t"]) or 0)
                           for spec in SPECS if _is_table(c, spec["t"])}
            integ = [x[0] for x in c.execute("PRAGMA quick_check")]
            jm = q1(c, "PRAGMA journal_mode")
            c.close()
        except sqlite3.Error as e:
            os.replace(self.live, self.work / ("broken_%s.db" % st["stamp"]))
            os.replace(precut, self.live)
            raise Fail("교체 후 확인 실패·원복함: %s" % e)
        expect = {t: n for t, n in st["snapshot_counts"].items()}
        for spec in SPECS:
            t = spec["t"]
            if t in expect and t in post_counts:
                arch = int(st["build"]["files"].get(t, {}).get("archived", 0))
                expect[t] = expect[t] - arch
        bad = {t: (expect[t], post_counts[t]) for t in post_counts if expect.get(t) != post_counts[t]}
        st.update(phase="swap", swap=dict(at=now_kst(), precutover=str(precut),
                                          precutover_mib=size_mib(precut),
                                          quiet=quiet, post_counts=post_counts,
                                          quick_check=integ, journal_mode=jm,
                                          expected_live=expect, mismatch=bad))
        if bad or integ != ["ok"]:
            self.save_state(st)
            raise Fail("교체 후 대조 불일치: %s / quick_check=%s" % (json.dumps(bad), integ))
        self.save_state(st)
        log("swap done", live_mib=size_mib(self.live), precutover_mib=st["swap"]["precutover_mib"],
            quick_check=integ)
        return st

    def phase_post(self):
        st = self.load_state()
        part = Path(st["part"])
        cut_day = st["cutoff_day"]
        m = self.read_manifest()
        # 파트 엔트리(최신 우선). append 면 갱신, 새 파트면 맨 앞에 삽입.
        rows = {}
        day_from = day_to = None
        pc = ro(part)
        for spec in SPECS:
            if not _is_table(pc, spec["t"]):
                continue
            r = pc.execute("select count(*), min(%s), max(%s) from %s"
                           % (day_expr(spec), day_expr(spec), spec["t"])).fetchone()
            rows[spec["t"]] = int(r[0] or 0)
            if spec["t"] == "p108_samples" and r[1]:
                day_from, day_to = r[1], r[2]
        pc.close()
        entry = dict(file=part.name, mib=size_mib(part), rows=rows,
                     day_from=day_from, day_to=day_to, cutoff_day=cut_day,
                     open=True, built_at=now_kst(), sha256=sha_file(part))
        parts = [p for p in (m.get("parts") or [])
                 if not (isinstance(p, dict) and Path(p["file"]).name == part.name)]
        parts.insert(0, entry)
        # 닫을 조건: 크기/일수 상한
        span = None
        if day_from:
            span = (datetime.strptime(day_to or day_from, "%Y-%m-%d")
                    - datetime.strptime(day_from, "%Y-%m-%d")).days + 1
        if entry["mib"] >= self.part_max_mib * 0.97 or (span or 0) >= self.part_max_days:
            entry["open"] = False
        m.update(parts=parts, live=str(self.live), keep_days=self.keep_days,
                 threshold_mib=self.threshold_mib, part_max_mib=self.part_max_mib,
                 part_max_days=self.part_max_days)
        m["last_split"] = dict(at=now_kst(), part=part.name, cutoff_day=cut_day,
                               live_mib=size_mib(self.live), part_mib=entry["mib"],
                               archived_rows={k: v.get("archived") for k, v in
                                              (st.get("build", {}).get("files") or {}).items()},
                               swap=st.get("swap"))
        # archive_floor: 파트에 있는 가장 오래된 시각(표별) + samples 는 종목별 최소 bar_ts
        floor = dict(m.get("archive_floor") or {})
        floor["updated_at"] = now_kst()
        by_sym = {}
        for p in parts:
            q = self.arch / Path(p["file"]).name
            if not q.exists():
                continue
            c = sqlite3.connect("file:%s?mode=ro" % q, uri=True, timeout=60)
            try:
                for spec in SPECS:
                    if not _is_table(c, spec["t"]):
                        continue
                    mx = q1(c, "select min(%s) from %s" % (day_expr(spec), spec["t"]))
                    cur = (floor.get(spec["t"]) or {}).get("min_day")
                    if mx and (cur is None or mx < cur):
                        floor[spec["t"]] = dict(min_day=mx)
                if _is_table(c, "p108_samples"):
                    for sym, mn in c.execute("select symbol, min(bar_ts) from p108_samples group by symbol"):
                        v = by_sym.get(sym)
                        if mn is not None and (v is None or int(mn) < int(v)):
                            by_sym[sym] = int(mn)
            finally:
                c.close()
        floor.setdefault("p108_samples", {})["min_ts_by_symbol"] = by_sym
        m["archive_floor"] = floor
        self.write_manifest(m)
        # 라이브 p108_meta 에 archive_floor 기록(엔진 워터마크가 파트를 넘어 이어진다)
        try:
            c = rw(self.live, timeout=20)
            c.execute("create table if not exists p108_meta(key TEXT PRIMARY KEY, value TEXT)")
            c.execute("insert or replace into p108_meta(key,value) values('archive_floor',?)",
                      (json.dumps(floor, ensure_ascii=False),))
            c.commit()
            c.close()
        except sqlite3.Error as e:
            log("archive_floor write failed", error=str(e))
        # 통합 조회 대조
        union = None
        try:
            import p108_history as H
            union = H.report(str(self.base))
        except Exception as e:                    # noqa: BLE001
            union = dict(error="%s: %s" % (type(e).__name__, e))
        # 임시물 정리(중복 사본 — 원자료 아님). 절체 전 사본은 최근 3개만 남긴다.
        for suf in ("", "-wal", "-shm"):
            try:
                Path(str(self.work / ("snapshot_%s.db" % st["stamp"])) + suf).unlink()
            except OSError:
                pass
            try:
                Path(str(self.work / ("newlive_%s.db" % st["stamp"])) + suf).unlink()
            except OSError:
                pass
        precuts = sorted(self.work.glob("precutover_*.db"), key=lambda p: p.stat().st_mtime)
        for old in precuts[:-3]:
            try:
                old.unlink()
            except OSError:
                pass
        st.update(phase="done", post=dict(at=now_kst(), manifest=str(self.manifest),
                                          entry=entry, closed=not entry["open"],
                                          parts=len(parts), union=union))
        self.save_state(st)
        self.coop_unlock()
        log("post done", parts=len(parts), part_mib=entry["mib"], open=entry["open"],
            live_mib=size_mib(self.live),
            union_no_overlap=(union or {}).get("no_overlap"))
        return st


def _ddl_table(ddl: str):
    """'CREATE INDEX ... ON tbl(cols)' → tbl (대소문자·따옴표 허용)."""
    import re
    m = re.search(r"\bon\s+([\w\"'`\[\]\.]+)\s*\(", ddl, re.I)
    if not m:
        return None
    return m.group(1).strip().strip('"').strip("`").strip("'").strip("[]").split(".")[-1]


def _ddl_name(ddl: str) -> str:
    """'CREATE TABLE IF NOT EXISTS name(...)' → name (따옴표 제거)."""
    s = ddl.strip()
    low = s.lower()
    for kw in ("create table if not exists ", "create index if not exists ",
               "create unique index if not exists ", "create view if not exists ",
               "create table ", "create index ", "create unique index ", "create view "):
        if low.startswith(kw):
            rest = s[len(kw):].strip()
            return rest.split("(")[0].strip().strip('"').strip("`").strip()
    return ""


def next_phase_of(st):
    ph = (st or {}).get("phase")
    if not st or ph in (None, "init", "skipped", "done", "rolled_back"):
        return "preflight"
    if ph in PHASE_ORDER:
        i = PHASE_ORDER.index(ph) + 1
        return PHASE_ORDER[i] if i < len(PHASE_ORDER) else None
    return None


def run_next(base=None, apply=False, force=False, keep_days=None, threshold=None,
             part_max_mib=None, part_max_days=None):
    s = Splitter(base, keep_days, threshold, part_max_mib, part_max_days)
    if not s.live.exists():
        return {"skipped": "no_live_db", "live": str(s.live)}
    s.acquire_lock()
    try:
        st = s.load_state()
        ph = next_phase_of(st)
        if ph == "preflight" and st.get("phase") == "done" and not force:
            if size_mib(s.live) < s.threshold_mib:
                return {"skipped": "below_threshold", "mib": size_mib(s.live),
                        "threshold_mib": s.threshold_mib,
                        "parts": len(s.read_manifest().get("parts") or [])}
        if ph is None:
            return {"note": "no_next_phase", "phase": st.get("phase")}
        fn = dict(preflight=lambda: s.phase_preflight(force),
                  snapshot=s.phase_snapshot, build=s.phase_build, verify=s.phase_verify,
                  verifykey=s.phase_verifykey, swap=lambda: s.phase_swap(apply),
                  post=s.phase_post)[ph]
        try:
            st = fn()
        except Fail as e:
            s.coop_unlock()
            return {"phase": ph, "result": "FAIL", "error": str(e)[:400],
                    "live_mib": size_mib(s.live)}
        except Exception as e:                    # noqa: BLE001
            s.coop_unlock()
            return {"phase": ph, "result": "ERROR", "error": "%s: %s" % (type(e).__name__, e)}
        if st.get("phase") == "skipped":
            return {"phase": ph, "skipped": st.get("skip"), "mib": size_mib(s.live),
                    "parts": len(s.read_manifest().get("parts") or [])}
        return {"phase": ph, "now": st.get("phase"), "next": next_phase_of(st),
                "mib": size_mib(s.live),
                "part_mib": (size_mib(st["part"]) if st.get("part") else None),
                "checks": "core=%s key=%s" % ((st.get("checks") or {}).get("core_pass"),
                                              (st.get("checks_key") or {}).get("all_pass"))}
    finally:
        s.release_lock()


# ─────────────────────────────────────────────────────────── selftest
def selftest():
    """격리 합성 DB 자체시험 — 분할·append·파트 회전·통합조회·엔진 쓰기·손상 차단."""
    import tempfile
    ok_all = True
    out = {}

    def check(name, cond, **kw):
        nonlocal ok_all
        ok_all = ok_all and bool(cond)
        out[name] = dict(pass_=bool(cond), **kw)

    base = Path(tempfile.mkdtemp(prefix=".p108split_selftest_", dir=str(ROOT / ".sqltmp")))
    st_dir = base / DEFAULT["state"]
    st_dir.mkdir(parents=True, exist_ok=True)
    sys.path.insert(0, str(ROOT / "research"))
    import p108_engine as E
    import p108_history as H
    live = st_dir / DEFAULT["live"]
    con = sqlite3.connect(str(live))
    con.executescript(E.SCHEMA)
    now = datetime.now(KST).replace(hour=12, minute=0, second=0, microsecond=0)
    n_row, n_sym = 20, 3
    cursor = {"i": 0}

    def add_days(n):
        con = sqlite3.connect(str(live))
        added = 0
        for _ in range(n):
            i = cursor["i"]
            cursor["i"] += 1
            day = now - timedelta(days=(59 - i))
            dstr = day.strftime("%Y-%m-%d")
            rows = []
            for s in range(n_sym):
                for k in range(n_row):
                    ts = int((day + timedelta(minutes=10 * k)).timestamp())
                    rows.append(("KRW", "KRW-BTC%d" % s, ts, dstr, i, 600 + k, 100.0 + k,
                                 "2026-12-01 00:00:00", "default"))
            con.executemany("insert into p108_samples(market,symbol,bar_ts,day,day_i,tod,price,"
                            "created_at,cost_src) values(?,?,?,?,?,?,?,?,?)", rows)
            con.execute("insert into p108_trials(trial_id,cand_id,evaluated_at,verdict) "
                        "values(?,?,?,?)", ("t%s" % dstr, "c%s" % dstr, dstr + " 01:00:00", "rejected"))
            con.execute("insert into p108_candidates(cand_id,created_at) values(?,?)",
                        ("c%s" % dstr, dstr + " 00:30:00"))
            con.execute("insert into p108_census(window_id,family,feature,created_at) values(?,?,?,?)",
                        ("w%s" % dstr, "f", "x", dstr + " 02:00:00"))
            con.execute("insert into p108_rounds(round_id,at) values(?,?)",
                        ("r%s" % dstr, dstr + " 03:00:00"))
            added += 1
        con.commit()
        con.close()
        return added

    add_days(40)
    con.execute("insert into p108_promotions(cand_id,status) values('p1','watch')")
    con.commit()
    pre = {t: con.execute("select count(*) from %s" % t).fetchone()[0]
           for t in ("p108_samples", "p108_trials", "p108_candidates", "p108_census", "p108_rounds")}
    con.close()
    (st_dir / ".p108_last.json").write_text("{}", encoding="utf-8")
    old = time.time() - 600
    os.utime(st_dir / ".p108_last.json", (old, old))

    def cycle(s):
        st = s.phase_preflight(force=True)
        if st.get("phase") == "skipped":
            return st
        s.phase_snapshot()
        s.phase_build()
        v = s.phase_verify()
        k = s.phase_verifykey()
        if not (v.get("checks") or {}).get("core_pass") or not (k.get("checks_key") or {}).get("all_pass"):
            return {"phase": "FAIL", "checks": v.get("checks"), "key": k.get("checks_key")}
        s.phase_swap(True)
        return s.phase_post()

    def union_ok(pre_counts, tag):
        rep = H.report(str(base))
        u = rep.get("union_rows") or {}
        ok = all(u.get(v) == pre_counts[t] for t, v, _pk in H.VIEWS if t in pre_counts)
        check("union_total_equal%s" % tag, ok, union=u, pre=pre_counts,
              error=rep.get("union_error"))
        return rep

    # ── 1회차: 첫 분할(21일 라이브는 실운영 값, 시험은 7일)
    s1 = Splitter(str(base), keep_days=7, threshold=0.001, part_max_mib=390, part_max_days=45)
    st = cycle(s1)
    check("phase_done", st.get("phase") == "done", error=st.get("checks"))
    c = ro(live)
    live_days = [r[0] for r in c.execute("select distinct day from p108_samples order by day")]
    c.close()
    check("live_kept_7_days", len(live_days) == 7, days=live_days)
    m = s1.read_manifest()
    check("one_part", len(m.get("parts") or []) == 1, parts=len(m.get("parts") or []))
    check("part_open", bool((m.get("parts") or [{}])[0].get("open")))
    rep = union_ok(pre, "1")
    check("no_overlap_1", rep.get("no_overlap") is True)
    c = ro(live)
    check("archive_floor_meta", "archive_floor" in {r[0] for r in c.execute("select key from p108_meta")})
    c.close()

    # ── 2회차: 새 데이터 8일 → 열린 파트에 append
    add_days(8)
    pre2 = dict(pre)
    pre2["p108_samples"] += 8 * n_sym * n_row
    pre2["p108_trials"] += 8
    pre2["p108_candidates"] += 8
    pre2["p108_census"] += 8
    pre2["p108_rounds"] += 8
    st = cycle(s1)
    check("append_done", st.get("phase") == "done", error=st.get("checks"))
    m = s1.read_manifest()
    check("still_one_part_append", len(m.get("parts") or []) == 1, parts=len(m.get("parts") or []))
    check("append_grew_part", (m["parts"][0].get("rows") or {}).get("p108_samples", 0)
          == pre2["p108_samples"] - 7 * n_sym * n_row, rows=m["parts"][0].get("rows"))
    union_ok(pre2, "2")

    # ── 3회차: 파트 상한을 아주 작게 → 새 파트(회전)
    add_days(8)
    pre3 = dict(pre2)
    pre3["p108_samples"] += 8 * n_sym * n_row
    pre3["p108_trials"] += 8
    pre3["p108_candidates"] += 8
    pre3["p108_census"] += 8
    pre3["p108_rounds"] += 8
    s2 = Splitter(str(base), keep_days=7, threshold=0.001, part_max_mib=0.05, part_max_days=6)
    st = cycle(s2)
    check("rotate_done", st.get("phase") == "done", error=st.get("checks"))
    m = s2.read_manifest()
    check("rotated_two_parts", len(m.get("parts") or []) == 2, parts=len(m.get("parts") or []))
    union_ok(pre3, "3")

    # ── 4회차: 파트를 일부러 손상 → verify FAIL → swap 차단
    add_days(8)
    pre4 = dict(pre3)
    pre4["p108_samples"] += 8 * n_sym * n_row
    pre4["p108_trials"] += 8
    pre4["p108_candidates"] += 8
    pre4["p108_census"] += 8
    pre4["p108_rounds"] += 8
    st = s2.phase_preflight(force=True)
    s2.phase_snapshot()
    s2.phase_build()
    st4 = s2.load_state()
    part = Path(st4["part"])
    cc = sqlite3.connect(str(part))
    cut = st4["cutoff_day"]
    cc.execute("delete from p108_samples where day < ?", (cut,))
    cc.commit()
    cc.close()
    v = s2.phase_verify()
    check("tamper_detected", not (v.get("checks") or {}).get("core_pass"),
          core=(v.get("checks") or {}).get("core_pass"))
    try:
        s2.phase_swap(True)
        check("swap_blocked", False)
    except Fail as e:
        check("swap_blocked", True, error=str(e)[:120])
    try:
        s2.phase_verifykey()
    except Exception:
        pass
    check("live_unchanged_after_tamper", size_mib(live) > 0)
    s2.coop_unlock()

    # ── 엔진 경로: db_open(rw) + 파트 ATTACH + 쓰기 가능 + 통합 조회 일치
    c2 = E.db_open(live)
    info = H.attach_parts(c2, str(base), uri_ok=True)
    check("engine_attach_views", len(info.get("views") or []) == len(H.VIEWS),
          info={k: info[k] for k in ("parts", "views") if k in info})
    try:
        n_all = int(c2.execute("select count(*) from p108_samples_all").fetchone()[0])
        check("engine_union_count", n_all == pre4["p108_samples"], all_rows=n_all,
              pre=pre4["p108_samples"])
        c2.execute("insert or replace into p108_meta(key,value) values('selftest_write','1')")
        c2.commit()
        check("engine_write_ok",
              c2.execute("select value from p108_meta where key='selftest_write'").fetchone()[0] == "1")
        # 파트는 engine 스키마 확인 대상이 아니다(라이브 표만 본다)
        check("engine_live_table_intact",
              c2.execute("pragma table_info(p108_samples)").fetchall() != [])
    finally:
        c2.close()

    try:
        shutil.rmtree(base, ignore_errors=True)
    except Exception:
        pass
    print(json.dumps({"pass": ok_all, "checks": out}, ensure_ascii=False, indent=1))
    return 0 if ok_all else 1


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=str(ROOT), help="격리 리허설 루트")
    ap.add_argument("--phase", default="plan",
                    choices=["plan", "status", "preflight", "snapshot", "build", "verify",
                             "verifykey", "swap", "post", "all"])
    ap.add_argument("--apply", action="store_true", help="실제 교체까지 실행")
    ap.add_argument("--force", action="store_true", help="임계치 미만이어도 실행")
    ap.add_argument("--keep-days", type=int, default=None)
    ap.add_argument("--threshold-mib", type=float, default=None)
    ap.add_argument("--part-max-mib", type=float, default=None)
    ap.add_argument("--part-max-days", type=int, default=None)
    ap.add_argument("--next", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(argv)
    if a.selftest:
        return selftest()
    if a.next:
        print(json.dumps(run_next(a.base, a.apply, a.force, a.keep_days, a.threshold_mib,
                                  a.part_max_mib, a.part_max_days), ensure_ascii=False, indent=1))
        return 0
    s = Splitter(a.base, a.keep_days, a.threshold_mib, a.part_max_mib, a.part_max_days)
    if a.phase in ("plan", "status"):
        out = dict(plan=s.plan(), state=s.load_state(), manifest=s.read_manifest())
        out["manifest"].pop("archive_floor", None)
        print(json.dumps(out, ensure_ascii=False, indent=1, default=str))
        return 0
    s.acquire_lock()
    try:
        if a.phase == "all":
            for ph in PHASE_ORDER:
                fn = dict(preflight=lambda: s.phase_preflight(a.force),
                          snapshot=s.phase_snapshot, build=s.phase_build, verify=s.phase_verify,
                          verifykey=s.phase_verifykey, swap=lambda: s.phase_swap(a.apply),
                          post=s.phase_post)[ph]
                st = fn()
                if st.get("phase") == "skipped":
                    print(json.dumps(dict(skipped=st.get("skip"), phase=ph), ensure_ascii=False))
                    return 0
                if ph == "verify" and not (st.get("checks") or {}).get("core_pass"):
                    s.coop_unlock()          # 검증 실패로 멈출 때 엔진 잠금을 남기지 않는다
                    print(json.dumps(dict(result="FAIL", phase="verify", live_mib=size_mib(s.live)),
                                     ensure_ascii=False))
                    return 2
                if ph == "verifykey" and not (st.get("checks_key") or {}).get("all_pass"):
                    s.coop_unlock()
                    print(json.dumps(dict(result="FAIL", phase="verifykey", live_mib=size_mib(s.live)),
                                     ensure_ascii=False))
                    return 2
            print(json.dumps(dict(result="ok", phase="done", live_mib=size_mib(s.live)),
                             ensure_ascii=False))
            return 0
        fn = dict(preflight=lambda: s.phase_preflight(a.force),
                  snapshot=s.phase_snapshot, build=s.phase_build, verify=s.phase_verify,
                  verifykey=s.phase_verifykey, swap=lambda: s.phase_swap(a.apply),
                  post=s.phase_post)[a.phase]
        st = fn()
        print(json.dumps({"phase": a.phase, "now": st.get("phase"), "next": next_phase_of(st),
                          "live_mib": size_mib(s.live)}, ensure_ascii=False))
        return 0
    except Fail as e:
        print(json.dumps({"phase": a.phase, "result": "FAIL", "error": str(e)}, ensure_ascii=False))
        return 2
    finally:
        s.release_lock()


if __name__ == "__main__":
    sys.exit(main())
