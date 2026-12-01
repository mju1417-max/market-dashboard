#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/sqlite_diag.py — 41차 P1-A: SQLite 장애(잠금·CANTOPEN) **진단 수집** 공통 모듈.

왜 필요한가
  제40차까지 `SQLITE_CANTOPEN(14)`의 순간 예외 원문이 사라져 "임시파일 불가 + 잠금"이라는
  추정으로만 원인을 적었다. 다음 발생부터는 **같은 밤에 원인을 특정할 수 있도록** 실패 순간의
  상태를 한 묶음으로 남긴다 — 단, 비밀·절대경로·개인정보는 남기지 않는다(파일명·해시 접두어만).

수집 항목(field → 무엇을 답하는가)
  codes        SQLite 기본 코드·확장 코드·이름(예: 5 SQLITE_BUSY / 6 SQLITE_LOCKED / 14 SQLITE_CANTOPEN)
  message      예외 원문(문자열) + `message_redacted`(절대경로를 파일명으로 줄인 비식별본)
  db           DB·-wal·-shm 의 존재/크기/mtime/접근권한(읽기·쓰기)/디렉터리 쓰기 가능 여부
  conn         연결 모드(ro|rw|memory), journal_mode, busy_timeout, temp_store, 트랜잭션 상태
  sql          실패한 SQL(200자)과 그 단계(phase)·테이블
  contenders   같은 시점에 돌던 다른 파이썬 프로세스(명령 일부·PID·시작시각) — 잠금 경합 단서
  env          가용 디스크(workspace/tmp), MemAvailable, TMPDIR 쓰기 가능 여부, 열린 fd 수
  wal          wal_checkpoint(PASSIVE) 결과(busy/log/checkpointed) — 체크포인트가 막혔는지
  at           수집 시각

경계
  · 읽기만 한다(DB에 쓰지 않는다). `write_fallback()` 만 예외적으로 파일에 append 한다.
  · 실패 SQL 은 200자까지만, 값은 남기지 않는다(파라미터에 개인정보·비밀이 들어올 수 있다).
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from pathlib import Path

WS = Path("<WORKSPACE>")

# 기본 결과 코드(1차) — 확장 코드는 base | (sub << 8)
_BASE = {
    1: "SQLITE_ERROR", 2: "SQLITE_INTERNAL", 3: "SQLITE_PERM", 4: "SQLITE_ABORT",
    5: "SQLITE_BUSY", 6: "SQLITE_LOCKED", 7: "SQLITE_NOMEM", 8: "SQLITE_READONLY",
    9: "SQLITE_INTERRUPT", 10: "SQLITE_IOERR", 11: "SQLITE_CORRUPT", 12: "SQLITE_NOTFOUND",
    13: "SQLITE_FULL", 14: "SQLITE_CANTOPEN", 15: "SQLITE_PROTOCOL", 16: "SQLITE_EMPTY",
    17: "SQLITE_SCHEMA", 18: "SQLITE_TOOBIG", 19: "SQLITE_CONSTRAINT", 20: "SQLITE_MISMATCH",
    21: "SQLITE_MISUSE", 22: "SQLITE_NOLFS", 23: "SQLITE_AUTH", 24: "SQLITE_FORMAT",
    25: "SQLITE_RANGE", 26: "SQLITE_NOTADB", 27: "SQLITE_NOTICE", 28: "SQLITE_WARNING",
}
_SUB = {
    5: {0: "BUSY", 1: "BUSY_RECOVERY", 2: "BUSY_SNAPSHOT", 3: "BUSY_TIMEOUT"},
    6: {0: "LOCKED", 1: "LOCKED_SHAREDCACHE", 2: "LOCKED_VTAB"},
    8: {0: "READONLY", 1: "READONLY_RECOVERY", 2: "READONLY_CANTLOCK", 3: "READONLY_ROLLBACK",
        4: "READONLY_DBMOVED", 5: "READONLY_CANTINIT", 6: "READONLY_DIRECTORY"},
    10: {0: "IOERR", 1: "IOERR_READ", 2: "IOERR_SHORT_READ", 3: "IOERR_WRITE",
         4: "IOERR_FSYNC", 5: "IOERR_DIR_FSYNC", 6: "IOERR_TRUNCATE", 7: "IOERR_FSTAT",
         8: "IOERR_UNLOCK", 9: "IOERR_RDLOCK", 10: "IOERR_DELETE", 12: "IOERR_BLOCKED",
         13: "IOERR_NOMEM", 14: "IOERR_ACCESS", 15: "IOERR_CHECKRESERVEDLOCK",
         16: "IOERR_LOCK", 17: "IOERR_CLOSE", 18: "IOERR_DIR_CLOSE", 19: "IOERR_SHMOPEN",
         20: "IOERR_SHMSIZE", 21: "IOERR_SHMLOCK", 22: "IOERR_SHMMAP"},
    14: {0: "CANTOPEN", 1: "CANTOPEN_FULLPATH", 2: "CANTOPEN_ISDIR", 3: "CANTOPEN_NOTEMPDIR",
         4: "CANTOPEN_READONLY", 5: "CANTOPEN_NOTADB", 6: "CANTOPEN_TEMPFILE"},
    13: {0: "FULL", 1: "FULL_DIRFULL", 2: "FULL_DIRWRITE"},
    19: {0: "CONSTRAINT", 1: "CONSTRAINT_CHECK", 2: "CONSTRAINT_COMMITHOOK",
         3: "CONSTRAINT_FOREIGNKEY", 4: "CONSTRAINT_FUNCTION", 5: "CONSTRAINT_NOTNULL",
         6: "CONSTRAINT_PRIMARYKEY", 7: "CONSTRAINT_TRIGGER", 8: "CONSTRAINT_UNIQUE",
         9: "CONSTRAINT_VTAB", 10: "CONSTRAINT_ROWID"},
    11: {0: "CORRUPT", 1: "CORRUPT_VTAB", 2: "CORRUPT_SEQUENCE", 3: "CORRUPT_INDEX"},
}


# 42차 P1-A: 연결 순서(이 순서를 바꾸면 오류 의미가 달라진다 — 진단에 그대로 남긴다).
CONNECT_ORDER = [
    "uri mode=ro|rw|rwc 로 connect(timeout=…)",
    "PRAGMA busy_timeout  ← 락 대기를 먼저 정한다(기본 0 이면 즉시 BUSY)",
    "PRAGMA temp_store    ← 2(MEMORY)·1(FILE)·0(DEFAULT). DEFAULT 는 작은 TMPDIR 에서 CANTOPEN 을 만든다",
    "PRAGMA journal_mode  ← 읽기 연결에서는 wal 로 '읽기'만 한다(변경 아님)",
    "PRAGMA query_only=1  ← 운영 DB 보호(쓰기 금지)",
]
_TRACE = {}
LAST_CONNECT_ATTEMPT = {}   # 연결이 실패해 conn 이 없을 때도 순서를 진단에 남기기 위한 기록


def connect_ro(path, busy_ms=8000, temp_store="MEMORY", timeout=20, extra=None):
    """읽기 전용 연결을 **정해진 순서**로 열고 그 순서를 진단용으로 남긴다(42차 P1-A).

    운영 DB 를 쓰지 않는다(mode=ro + query_only). 임시 정렬은 기본 MEMORY.
    """
    p = Path(str(path))
    uri = "file:%s?mode=ro" % p
    rec = dict(path_name=p.name, opened_at=time.strftime("%Y-%m-%d %H:%M:%S"),
               steps=[], temp_store_requested=temp_store, busy_ms=busy_ms,
               sqlite_version=sqlite3.sqlite_version, threadsafety=sqlite3.threadsafety)
    LAST_CONNECT_ATTEMPT.clear()
    LAST_CONNECT_ATTEMPT.update(rec)
    conn = sqlite3.connect(uri, uri=True, timeout=timeout)
    try:
        conn.execute("PRAGMA busy_timeout=%d" % int(busy_ms))
        rec["steps"].append("busy_timeout")
        conn.execute("PRAGMA temp_store=%s" % ("MEMORY" if str(temp_store).upper().startswith("MEM")
                                               else ("FILE" if str(temp_store).upper() in ("1", "FILE")
                                                     else "0")))
        rec["steps"].append("temp_store")
        try:
            jm = conn.execute("PRAGMA journal_mode").fetchone()
            rec["journal_mode"] = (jm[0] if jm else None)
        except sqlite3.Error as exc:
            rec["journal_mode_error"] = codes(exc)
        rec["steps"].append("journal_mode(read)")
        conn.execute("PRAGMA query_only=1")
        rec["steps"].append("query_only")
        rec["ok"] = True
    except sqlite3.Error as exc:
        rec["ok"] = False
        rec["error"] = codes(exc)
        rec["connect_order"] = CONNECT_ORDER
        LAST_CONNECT_ATTEMPT.update(rec)
        _TRACE[id(conn)] = rec
        raise
    finally:
        _TRACE[id(conn)] = rec
    return conn


def code_name(code):
    """확장 코드 → (base_name, sub_name, full_name). 모르는 코드는 None 으로 정직하게."""
    if code is None:
        return None, None, None
    try:
        code = int(code)
    except (TypeError, ValueError):
        return None, None, None
    base = code & 0xFF
    sub = (code >> 8) & 0xFF
    b = _BASE.get(base)
    if not b:
        return None, None, None
    s = (_SUB.get(base) or {}).get(sub)
    full = b if not sub else (f"{b}_{s}" if s else f"{b}+{sub}")
    return b, s, full


def codes(exc):
    """sqlite3 예외(또는 어떤 예외)의 코드 정보. 파이썬 3.11+ 의 sqlite_errorcode 사용."""
    ec = getattr(exc, "sqlite_errorcode", None)
    en = getattr(exc, "sqlite_errorname", None)
    base, sub, full = code_name(ec)
    return dict(errorcode=ec, errorname=en, base=base, sub=sub, full=full,
                extended_known=(bool(full) if ec is not None else None),
                python_exc=type(exc).__name__ if exc is not None else None)


def redact(text, keep=240):
    """절대경로를 파일명으로 줄인 비식별 원문(개인정보·사용자명·절대경로 제거)."""
    if text is None:
        return None
    s = str(text)
    try:
        parts = []
        for tok in s.replace("\n", " ").split(" "):
            if tok.startswith("/") and tok.count("/") >= 2:
                tok = os.path.basename(tok.rstrip("/")) or "<path>"
            parts.append(tok)
        s = " ".join(parts)
    except Exception:
        pass
    return s[:keep]


def file_state(path):
    """DB·WAL·SHM 의 존재/크기/권한 — CANTOPEN 의 1차 단서."""
    out = {}
    if not path:
        return out
    p = Path(str(path))
    for suf in ("", "-wal", "-shm", "-journal"):
        f = Path(str(p) + suf)
        key = suf.lstrip("-") or "db"
        rec = {"name": f.name, "exists": f.exists()}
        try:
            st = f.stat()
            rec.update(size=st.st_size, mtime=int(st.st_mtime), mode=oct(st.st_mode & 0o777),
                       uid=st.st_uid, is_dir=bool(st.st_mode & 0o040000))
        except OSError as exc:
            rec["stat_error"] = "%s" % type(exc).__name__
        rec["readable"] = os.access(f, os.R_OK)
        rec["writable"] = os.access(f, os.W_OK)
        out[key] = rec
    d = p.parent
    try:
        st = d.stat()
        out["dir"] = {"name": d.name, "exists": True, "mode": oct(st.st_mode & 0o777),
                      "writable": os.access(d, os.W_OK | os.X_OK),
                      "readable": os.access(d, os.R_OK | os.X_OK)}
    except OSError as exc:
        out["dir"] = {"exists": False, "error": type(exc).__name__}
    return out


def conn_state(conn):
    """연결 모드·PRAGMA 상태 — 읽기전용/WAL/임시파일 설정이 원인인지 판별."""
    out = {}
    if conn is None:
        return out
    for key, sql in (("journal_mode", "PRAGMA journal_mode"),
                     ("busy_timeout", "PRAGMA busy_timeout"),
                     ("temp_store", "PRAGMA temp_store"),
                     ("synchronous", "PRAGMA synchronous"),
                     ("page_count", "PRAGMA page_count"),
                     ("freelist", "PRAGMA freelist_count"),
                     ("query_only", "PRAGMA query_only")):
        try:
            r = conn.execute(sql).fetchone()
            out[key] = (r[0] if r else None)
        except sqlite3.Error as exc:
            out[key] = {"error": type(exc).__name__}
    try:
        out["databases"] = [{"name": r[1], "file": os.path.basename(r[2]) if r[2] else None}
                            for r in conn.execute("PRAGMA database_list")]
    except sqlite3.Error:
        pass
    try:
        out["in_transaction"] = bool(conn.in_transaction)
    except Exception:
        pass
    out["sqlite_version"] = sqlite3.sqlite_version
    # 42차 P1-A: 어떤 순서로 연결을 열었는지(없으면 '추적 안 됨'이라고 남긴다)
    tr = _TRACE.get(id(conn))
    if tr:
        out["connect_order"] = CONNECT_ORDER
        out["connect_steps"] = tr.get("steps")
        out["temp_store_requested"] = tr.get("temp_store_requested")
        out["busy_ms_requested"] = tr.get("busy_ms")
    else:
        out["connect_order"] = None
        out["connect_order_note"] = "이 연결은 connect_ro() 로 열리지 않아 순서를 추적하지 못했다(PRAGMA 값으로 추정)."
        if LAST_CONNECT_ATTEMPT:
            out["connect_attempt"] = dict(LAST_CONNECT_ATTEMPT)
    return out


def wal_state(conn):
    """PRAGMA wal_checkpoint(PASSIVE) — busy>0 이면 체크포인트가 막혀 WAL 이 커진다."""
    if conn is None:
        return None
    try:
        r = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        return dict(busy=int(r[0]), log_pages=int(r[1]), checkpointed=int(r[2]))
    except sqlite3.Error as exc:
        return {"error": type(exc).__name__, "message": redact(str(exc), 120)}


def contenders(limit=12, db_path=None):
    """같은 시점의 다른 파이썬 프로세스 — 잠금 경합 힌트(명령 일부·PID·시작시각·DB fd 보유).

    42차 P1-A 보강: 그 프로세스가 **문제의 DB(-wal 포함)를 실제로 열고 있는지**(fd 링크)와
    POSIX 잠금(/proc/locks)을 함께 본다. '누가 잡고 있는지'를 추정하지 않고 증거로 남긴다.
    """
    out = []
    me = os.getpid()
    want = set()
    if db_path:
        p = str(db_path)
        want = {p, p + "-wal", p + "-shm", p + "-journal"}
    try:
        for d in Path("/proc").iterdir():
            if not d.name.isdigit() or int(d.name) == me:
                continue
            try:
                cmd = (d / "cmdline").read_bytes().replace(b"\x00", b" ").decode("utf-8", "replace")
            except Exception:
                continue
            if "python" not in cmd and "sqlite" not in cmd.lower():
                continue
            keep = [t for t in cmd.split() if t.endswith(".py") or t.endswith(".sh")
                    or t in ("python3", "python", "sh")]
            rec = {"pid": int(d.name), "cmd": " ".join(os.path.basename(t) if t.startswith("/")
                                                       else t for t in keep)[:180]}
            try:
                st = (d / "stat").read_text().split()
                age = time.time() - (int(_boot_ts()) + int(st[21]) / os.sysconf("SC_CLK_TCK"))
                rec["age_s"] = round(age, 1)
            except Exception:
                pass
            if want:
                held = []
                try:
                    for fd in (d / "fd").iterdir():
                        try:
                            tgt = os.readlink(str(fd))
                        except OSError:
                            continue
                        if tgt in want:
                            held.append(os.path.basename(tgt))
                except OSError:
                    pass
                rec["holds_db_fd"] = sorted(set(held)) if held else []
            out.append(rec)
    except Exception:
        pass
    # POSIX 잠금(/proc/locks) 중 우리 DB inode 에 걸린 것 — 같은 정보를 커널 쪽에서 한 번 더
    if db_path:
        try:
            inos = set()
            for suf in ("", "-wal", "-shm"):
                f = Path(str(db_path) + suf)
                if f.exists():
                    inos.add(f.stat().st_ino)
            locks = []
            for line in Path("/proc/locks").read_text().splitlines():
                parts = line.split()
                if len(parts) < 6:
                    continue
                # 42: POSIX  ADVISORY  WRITE 12345 00:2c:1234567 0 EOF
                try:
                    ino = int(parts[5].split(":")[-1])
                except Exception:
                    continue
                if ino in inos:
                    locks.append(dict(type=parts[1], kind=parts[2], pid=int(parts[4]), ino=ino))
            if locks:
                out.append({"_posix_locks": locks})
        except Exception:
            pass
    return out[:limit]


_BOOT = None


def _boot_ts():
    global _BOOT
    if _BOOT is None:
        try:
            for line in Path("/proc/stat").read_text().splitlines():
                if line.startswith("btime"):
                    _BOOT = float(line.split()[1])
                    break
        except Exception:
            _BOOT = time.time()
    return _BOOT


def env_state():
    """디스크·메모리·TMPDIR·fd — CANTOPEN/IOERR 의 환경 단서(값은 정수만)."""
    out = {}
    for key, p in (("workspace", str(WS)), ("tmpdir", os.environ.get("TMPDIR") or "/tmp")):
        try:
            sv = os.statvfs(p)
            out[key] = {"free_mb": round(sv.f_bavail * sv.f_frsize / 1048576, 1),
                        "free_inodes": int(sv.f_favail), "writable": os.access(p, os.W_OK)}
        except OSError as exc:
            out[key] = {"error": type(exc).__name__}
    try:
        probe = Path(os.environ.get("TMPDIR") or "/tmp") / (".diag_probe_%d" % os.getpid())
        probe.write_text("x", encoding="utf-8")
        probe.unlink()
        out["tmpdir_write"] = True
    except Exception as exc:
        out["tmpdir_write"] = False
        out["tmpdir_error"] = type(exc).__name__
    try:
        mem = {}
        for line in Path("/proc/meminfo").read_text().splitlines():
            k, _, v = line.partition(":")
            if k in ("MemTotal", "MemAvailable", "MemFree", "Committed_AS"):
                mem[k] = int(v.split()[0])
        out["mem_kb"] = mem
    except Exception:
        pass
    try:
        out["open_fds"] = len(os.listdir("/proc/self/fd"))
    except Exception:
        pass
    return out


def diagnose(exc=None, *, db_path=None, conn=None, sql=None, phase=None, table=None,
             note=None, include_env=True, include_contenders=True, extra=None):
    """실패 1건의 진단 묶음. 어떤 값이 없으면 **없다고** 남긴다(추측으로 채우지 않는다)."""
    rec = dict(at=time.strftime("%Y-%m-%d %H:%M:%S"), phase=phase, table=table,
               codes=codes(exc),
               message=(str(exc)[:400] if exc is not None else None),
               message_redacted=redact(exc, 400),
               sql=(str(sql)[:200] if sql else None),
               note=note)
    try:
        rec["db"] = file_state(db_path)
    except Exception as e1:
        rec["db"] = {"error": type(e1).__name__}
    try:
        rec["conn"] = conn_state(conn)
        if conn is None and LAST_CONNECT_ATTEMPT:
            rec["connect_attempt"] = dict(LAST_CONNECT_ATTEMPT)
            rec["connect_order"] = CONNECT_ORDER
        rec["wal"] = wal_state(conn)
    except Exception as e2:
        rec["conn"] = {"error": type(e2).__name__}
    if include_env:
        try:
            rec["env"] = env_state()
        except Exception as e3:
            rec["env"] = {"error": type(e3).__name__}
    if include_contenders:
        try:
            rec["contenders"] = contenders(db_path=db_path)
        except Exception as e4:
            rec["contenders"] = {"error": type(e4).__name__}
    if include_env:
        # 42차 P1-A: 임시파일을 **실제로 만들 수 있는지** 격리 진단(운영 DB 무접촉)
        try:
            rec["temp_probe"] = temp_probe()
        except Exception as e5:
            rec["temp_probe"] = {"error": type(e5).__name__, "message": str(e5)[:120]}
    if extra:
        try:
            rec["extra"] = extra
        except Exception:
            pass
    return rec


# ───────────────────────────────── 42차 P1-A: 임시파일 실제 생성 테스트
def temp_probe(n_rows=60000, run_dir=None):
    """SQLite 가 **실제로 임시 정렬 파일을 만들 수 있는지** 격리 측정한다(운영 DB 에 쓰지 않는다).

    방법: 자식 프로세스에서 (1) 격리 디렉터리에 scratch DB 를 만들고 6만행 정렬을 돌린다.
          (2) TMPDIR 을 정상(/tmp)과 **없는 경로**로 각각 주어 성공·실패를 같은 조건에서 비교한다.
          (3) temp_store=MEMORY 로 같은 정렬을 돌려 **최대 RSS**를 잰다 → OOM 위험 추정의 실측 바탕.

    반환: 각 경우의 ok / extended code / 소요초 / peak RSS. 실패하면 그 코드가 곧 CANTOPEN 의 정체다.
    """
    import subprocess
    import sys
    import tempfile

    base = Path(run_dir) if run_dir else (WS / "research" / (".diag_tmp_%d" % os.getpid()))
    base = Path(base)
    base.mkdir(parents=True, exist_ok=True)
    child = base / "child.py"
    scratch = base / "scratch.db"
    results = {}

    prog = r'''
import json, os, sqlite3, sys, time
n = int(sys.argv[1]); path = sys.argv[2]; mode = sys.argv[3]

def peak_kb():
    for line in open("/proc/self/status"):
        if line.startswith("VmHWM"):
            return int(line.split()[1])
    return None

def rss_kb():
    for line in open("/proc/self/status"):
        if line.startswith("VmRSS"):
            return int(line.split()[1])
    return None

out = dict(mode=mode, n=n, tmpdir=os.environ.get("TMPDIR"), base_peak_kb=None, peak_kb=None)
t0 = time.time()
c = sqlite3.connect(path)
c.execute("PRAGMA journal_mode=OFF")
c.execute("PRAGMA synchronous=OFF")
c.execute("PRAGMA temp_store=%s" % ("MEMORY" if mode == "memory" else "FILE"))
c.execute("PRAGMA cache_size=-64")           # 64KB — 정렬이 반드시 외부로 넘어가게 한다
c.execute("create table if not exists t(a integer, b integer, c text)")
c.execute("delete from t")
c.executemany("insert into t values(?,?,?)",
              ((i, (i * 7919) % 100003, "x" * 40) for i in range(n)))
c.commit()
out["base_peak_kb"] = peak_kb(); out["base_rss_kb"] = rss_kb()
try:
    # 정렬 + 그룹 — 임시 B-tree/정렬 파일이 필요하다
    rows = c.execute("select count(*) from (select a from t order by b, c)").fetchone()[0]
    g = c.execute("select b % 97, count(*), sum(a) from t group by 1 order by 2 desc").fetchall()
    out.update(ok=True, rows=rows, groups=len(g))
except sqlite3.Error as e:
    out.update(ok=False, error="%s: %s" % (type(e).__name__, str(e)[:160]),
               errorcode=getattr(e, "sqlite_errorcode", None),
               errorname=getattr(e, "sqlite_errorname", None))
finally:
    out["peak_kb"] = peak_kb(); out["end_rss_kb"] = rss_kb()
    out["sec"] = round(time.time() - t0, 3)
print(json.dumps(out))
'''
    child.write_text(prog, encoding="utf-8")
    cases = [("file_tmp_ok", "TMPDIR=/tmp", "file"),
             ("file_tmp_missing", "TMPDIR=/nonexistent_tmpdir_42", "file"),
             ("memory_tmp_ok", "TMPDIR=/tmp", "memory")]
    for label, env_kv, mode in cases:
        env = dict(os.environ)
        k, _, v = env_kv.partition("=")
        env[k] = v
        try:
            r = subprocess.run([sys.executable, str(child), str(n_rows), str(scratch), mode],
                               capture_output=True, text=True, timeout=180, env=env)
            try:
                results[label] = json.loads((r.stdout or "{}").strip().splitlines()[-1])
            except Exception:
                results[label] = {"ok": False, "stdout": (r.stdout or "")[-200:],
                                  "stderr": (r.stderr or "")[-200:], "rc": r.returncode}
        except subprocess.TimeoutExpired:
            results[label] = {"ok": False, "error": "timeout"}
        try:
            scratch.unlink(missing_ok=True)
        except Exception:
            pass
    # 해석: 같은 정렬이 정상 TMPDIR 에서는 되고 없는 TMPDIR 에서는 CANTOPEN 이면 원인이 임시디렉터리다
    ok = (results.get("file_tmp_ok") or {}).get("ok")
    bad = results.get("file_tmp_missing") or {}
    mem = results.get("memory_tmp_ok") or {}
    results["verdict"] = dict(
        tempdir_required=(ok is True and bad.get("ok") is False),
        missing_tmpdir_errorcode=bad.get("errorcode"),
        missing_tmpdir_errorname=bad.get("errorname"),
        memory_avoids_tempdir=(mem.get("ok") is True),
        memory_peak_kb=mem.get("peak_kb"), memory_delta_kb=(
            (mem.get("peak_kb") or 0) - (mem.get("base_peak_kb") or 0) if mem.get("peak_kb") else None),
        note=("같은 정렬을 TMPDIR 만 바꿔 두 번 돌린다. '정상 ok · 없는 경로 실패'면 "
              "CANTOPEN 의 원인이 임시디렉터리이고, memory 모드가 그것을 피한다는 뜻이다."))
    return dict(n_rows=n_rows, dir=base.name, cases=results, verdict=results["verdict"])


def dump(rec, path):
    """진단 묶음을 한 줄 JSON 으로 append(원장에 못 쓸 때의 폴백). 실패해도 예외를 올리지 않는다."""
    try:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False, default=str)[:20000] + "\n")
        return True
    except Exception:
        return False


if __name__ == "__main__":
    # 자체 점검: 존재하지 않는 디렉터리의 DB 를 열어 CANTOPEN 진단이 채워지는지.
    import sys
    target = sys.argv[1] if len(sys.argv) > 1 else "/proc/definitely_not_here/x.db"
    try:
        sqlite3.connect(target).execute("select 1")
        print(json.dumps({"unexpected": "opened"}, ensure_ascii=False))
    except sqlite3.Error as exc:
        print(json.dumps(diagnose(exc, db_path=target, sql="select 1", phase="connect"),
                         ensure_ascii=False, indent=1, default=str))
