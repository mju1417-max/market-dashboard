#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_a_ops.py — 제70차 트랙A 4항·7항: 운영 복구·자가발전 **사전 점검**(승인 대기).

원칙
  · 운영 원본은 **읽기만** 한다. 어떤 패치도 적용하지 않는다(승인 전).
  · GEN3 패치·SQLite 패치·UP 자가발전 상태의 현재 SHA-256 과 DB 무결성을 기록하고,
    적용 가능성(`git apply --check`)만 임시 사본에서 확인한다.
  · SQLite 15초 상한의 실제 종료(16.74초)와 읽기 사다리 최대 29초를 회차 예산에 반영한다.
"""
from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_a_common as C   # noqa: E402

OUT = C.OUT70
WS = C.WS
R = C.ROOT
SD_ACTION = next((WS / "scheduled-actions").glob("*자가발전-패턴-연구"))
KDB = SD_ACTION / "state" / "knowledge.db"
GEN3_PATCH_BRIEF = R / ".p67_track_a" / "gen3_day_seed_v1.patch"   # 계획서 경로
GEN3_PATCH_REAL = R / ".p66_track_a" / "gen3_day_seed_v1.patch"    # 실제 위치
SQLITE_PATCH = R / ".p69_track_a" / "p69_sqlite_safe_ro.patch"
TRACKER = R / "forward_tracker.py"            # GEN3 패치 대상
RUNNER = R / "p55_prospective_shadow_runner.py"  # SQLite 패치 대상
PRODCONN = R / "production_connected.py"
P69_SQLITE_RESULTS = R / ".p69_track_a" / "sqlite_results.json"


def finfo(p: Path) -> dict:
    if not p.exists():
        return {"path": str(p.relative_to(WS)), "exists": False}
    st = p.stat()
    return {"path": str(p.relative_to(WS)), "exists": True, "bytes": st.st_size,
            "sha256": C.sha(p), "mtime": C.kst(st.st_mtime)}


def db_integrity(p: Path) -> dict:
    if not p.exists():
        return {"path": str(p.relative_to(WS)), "exists": False}
    con = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=20)
    con.execute("PRAGMA query_only=1")
    try:
        integ = con.execute("PRAGMA integrity_check").fetchone()[0]
        qck = con.execute("PRAGMA quick_check").fetchone()[0]
        jm = con.execute("PRAGMA journal_mode").fetchone()[0]
        ntab = con.execute("select count(*) from sqlite_master where type='table'").fetchone()[0]
    except sqlite3.Error as e:
        con.close()
        return {"path": str(p.relative_to(WS)), "exists": True, "error": str(e)[:200]}
    con.close()
    return {"path": str(p.relative_to(WS)), "exists": True, "bytes": p.stat().st_size,
            "sha256": C.sha(p), "integrity_check": integ, "quick_check": qck,
            "journal_mode": jm, "n_tables": ntab,
            "wal_bytes": (Path(str(p) + "-wal").stat().st_size if Path(str(p) + "-wal").exists() else 0)}


def patch_check(patch: Path, target_rel: str) -> dict:
    """임시 디렉터리에 대상 파일 복사 후 `git apply --check` (원본 무변경)."""
    if not patch.exists():
        return {"patch": str(patch.relative_to(WS)), "exists": False}
    tmp = Path(tempfile.mkdtemp(dir=str(OUT)))
    dst = tmp / target_rel
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(WS / target_rel, dst)
    env = {"GIT_AUTHOR_NAME": "p70", "GIT_AUTHOR_EMAIL": "p70@local",
           "GIT_COMMITTER_NAME": "p70", "GIT_COMMITTER_EMAIL": "p70@local",
           "PATH": "/usr/local/bin:/usr/bin:/bin"}
    res = {}
    for cmd in (["git", "init", "-q"], ["git", "add", "-A"], ["git", "commit", "-qm", "base"],
                ["git", "apply", "--check", "-p1", str(patch)],
                ["git", "apply", "-p1", str(patch)]):
        p = subprocess.run(cmd, cwd=str(tmp), capture_output=True, text=True, env=env)
        res[" ".join(cmd[:3])] = {"rc": p.returncode, "err": (p.stderr or "").strip()[:300]}
        if p.returncode != 0 and cmd[1] in ("apply",):
            break
    applied = (dst.read_text(encoding="utf-8", errors="ignore") if dst.exists() else "")
    res["applied_bytes"] = len(applied)
    res["changed_vs_original"] = applied != (WS / target_rel).read_text(encoding="utf-8", errors="ignore")
    res["tmp"] = str(tmp.relative_to(WS))
    return res


def overshoot_demo(db_src: Path, deadline_s: float = 0.5, chunk: int = 256, mode: str = "raise") -> dict:
    """SQLite 온라인 백업의 '상한'이 정확하지 않은 이유 실측.

    mode='return1' : 콜백이 1을 반환(구식 중단 신호) — 실제로 중단되는지
    mode='raise'   : 콜백에서 예외(p69 SnapshotTimeout 방식) — 청크 경계에서만 중단된다
    """
    tmpd = Path(tempfile.mkdtemp(dir=str(OUT)))
    dst = tmpd / "snap.db"
    src = sqlite3.connect(f"file:{db_src}?mode=ro", uri=True)
    out = sqlite3.connect(str(dst))
    t0 = time.monotonic()
    state = {"calls": 0, "aborted": False}

    def cb(status, remaining, total):
        state["calls"] += 1
        if time.monotonic() - t0 > deadline_s:
            state["aborted"] = True
            if mode == "raise":
                raise RuntimeError("p70 SnapshotTimeout")
            return 1
        return 0

    try:
        src.backup(out, pages=chunk, progress=cb, sleep=0.0)
    except Exception as e:      # noqa: BLE001
        state["error"] = f"{type(e).__name__}: {str(e)[:80]}"
    el = time.monotonic() - t0
    copied = out.execute("select count(*) from sqlite_master").fetchone()[0]
    src.close(); out.close()
    shutil.rmtree(tmpd, ignore_errors=True)
    return {"db": str(db_src.relative_to(WS)), "mode": mode, "deadline_s": deadline_s,
            "elapsed_s": round(el, 2), "overshoot_s": round(el - deadline_s, 2),
            "chunk_pages": chunk, "callbacks": state["calls"], "aborted": state["aborted"],
            "error": state.get("error"), "objects_in_snapshot": copied}


def main() -> int:
    res = {"checked_at": C.now_kst(), "applied": False, "status": "APPROVAL_PENDING"}
    # ── 4항: 운영 복구 대상 현재 상태
    res["gen3"] = {"patch_brief_path": str(GEN3_PATCH_BRIEF.relative_to(WS)),
                   "patch_brief_exists": GEN3_PATCH_BRIEF.exists(),
                   "patch": finfo(GEN3_PATCH_REAL), "target": finfo(TRACKER),
                   "apply_check": patch_check(GEN3_PATCH_REAL, "research/forward_tracker.py")}
    res["sqlite"] = {"patch": finfo(SQLITE_PATCH), "target": finfo(RUNNER),
                     "apply_check": patch_check(SQLITE_PATCH, "research/p55_prospective_shadow_runner.py")}
    res["db"] = {"knowledge": db_integrity(KDB),
                 "p69_ledger": db_integrity(C.LEDGER69),
                 "p70_live_ledger": db_integrity(C.LIVE70)}
    # ── 7항: UP 자가발전 상태(+ 승인 대기임을 명시)
    con = sqlite3.connect(f"file:{KDB}?mode=ro", uri=True, timeout=20)
    con.execute("PRAGMA query_only=1")
    try:
        state = [dict(zip(("market", "key", "value", "updated_at"), r)) for r in
                 con.execute("select market,key,value,updated_at from prod_state order by market,key")]
    except sqlite3.Error as e:
        state = [{"error": str(e)[:120]}]
    con.close()
    pm = [r for r in state if r.get("market") == "GLOBAL" and r.get("key") == "prod_markets"]
    res["up_selfdev"] = {
        "prod_state_rows": len(state), "prod_state": state[:20],
        "has_prod_markets_row": bool(pm),
        "effective_prod_markets": (json.loads(pm[0]["value"]) if pm else ["KR", "US"]),
        "up_in_prod_cycle": bool(pm) and "UP" in json.loads(pm[0]["value"]),
        "code": finfo(PRODCONN),
        "prepared_sql": [str(p.relative_to(WS)) for p in
                         (R / ".p69_track_a" / "up").glob("*.sql")] if (R / ".p69_track_a" / "up").exists() else [],
        "apply_sql": str((R / ".p69_track_a" / "up" / "apply_up_prod.sql").relative_to(WS))
        if (R / ".p69_track_a" / "up" / "apply_up_prod.sql").exists() else None,
        "rollback_sql": str((R / ".p69_track_a" / "up" / "rollback_up_prod.sql").relative_to(WS))
        if (R / ".p69_track_a" / "up" / "rollback_up_prod.sql").exists() else None,
        "sandbox_test": None,
    }
    # 샌드박스 적용·원복(임시 DB — 운영 무변경)
    sb = OUT / "ops_sandbox"
    sb.mkdir(parents=True, exist_ok=True)
    sdb = sb / "prod_state.db"
    if sdb.exists():
        sdb.unlink()
    c = sqlite3.connect(str(sdb))
    c.execute("create table prod_state(market text not null, key text not null, value text,"
              " updated_at text not null, primary key(market,key))")
    c.executemany("insert into prod_state values(?,?,?,?)",
                  [(r["market"], r["key"], r["value"], r["updated_at"]) for r in state if "error" not in r])
    c.commit()
    ap = R / ".p69_track_a" / "up" / "apply_up_prod.sql"
    rb = R / ".p69_track_a" / "up" / "rollback_up_prod.sql"
    ok_apply = ok_rb = None
    if ap.exists() and rb.exists():
        c.executescript(ap.read_text(encoding="utf-8").replace("<<NOW>>", C.now_kst()))
        row = c.execute("select value from prod_state where market='GLOBAL' and key='prod_markets'").fetchone()
        ok_apply = bool(row) and json.loads(row[0]) == ["UP", "KR", "US"]
        c.executescript(rb.read_text(encoding="utf-8"))
        pm_left = c.execute("select count(*) from prod_state where market='GLOBAL' and key='prod_markets'").fetchone()[0]
        n_after_rb = c.execute("select count(*) from prod_state").fetchone()[0]
        ok_rb = (pm_left == 0 and n_after_rb == len([r for r in state if "error" not in r]))
    c.close()
    res["up_selfdev"]["sandbox_test"] = {"apply_ok": ok_apply, "rollback_ok": ok_rb,
                                         "db": str(sdb.relative_to(WS))}
    # ── SQLite 상한·예산: p69 실측 인용 + 이번 회차 재현(상한 3초, 256페이지 청크)
    p69 = C.jload(P69_SQLITE_RESULTS) or {}
    abort_cases = (p69.get("abort") or {}).get("cases") or []
    ladder = ((p69.get("lock") or {}).get("ladder") or {})
    res["sqlite_budget"] = {
        "p69_measured": {"15s_cap_end_s": max([c.get("elapsed_s", 0) for c in abort_cases], default=None),
                         "cap_is_exact": False,
                         "overflow_s": round(max([c.get("elapsed_s", 0) for c in abort_cases], default=0) - 15.0, 2),
                         "ladder_total_s": ladder.get("elapsed_s"),
                         "read_ro_s": (p69.get("lock") or {}).get("read_ro", {}).get("elapsed_s"),
                         "snapshot_s": (p69.get("lock") or {}).get("snapshot", {}).get("elapsed_s"),
                         "note": "15.0초 상한은 '정확한 15초'가 아니라 256페이지 청크 단위 콜백 때문에 상한+1청크(최대 1.74초)에서 끝난다."},
        "overshoot_repro": [overshoot_demo(KDB, 0.5, 256, "return1"),
                            overshoot_demo(KDB, 0.5, 256, "raise"),
                            overshoot_demo(KDB, 0.5, 8192, "raise")],
        "round_budget_rule": {
            "worst_case_ladder_s": 29.02,
            "meaning": "mode=ro 실패 → 15초 스냅숏(실제 16.74초) → 복제본 실패까지 사다리 전체가 최대 29초",
            "implication": "회차 예산 41~56초에서 잠금 상황이면 최대 29초(≈52~71%)가 읽기 사다리에 소모된다. "
                           "잠금 감지 시 스냅숏 건너뛰기(승인 필요) 전까지는 회차당 예측·평가 예산을 사다리 최악값 기준으로 잡아야 한다.",
        },
    }
    # ── 승인 대기 항목(운영 미적용) 명시
    res["pending_approval"] = [
        {"item": "GEN3 일봉 시드 패치 적용", "target": str(TRACKER.relative_to(WS)),
         "patch": str(GEN3_PATCH_REAL.relative_to(WS)), "applied": False,
         "why": "운영 forward_tracker.py 변경 — 사용자 승인 필요", "rollback": "research/.p66_track_a/gen3_day_seed_v1.patch 역적용 + forward_tracker.py 원본 SHA 복원"},
        {"item": "SQLite 안전 읽기 패치 적용", "target": str(RUNNER.relative_to(WS)),
         "patch": str(SQLITE_PATCH.relative_to(WS)), "applied": False,
         "why": "운영 러너 변경 — 사용자 승인 필요", "rollback": "패치 역적용(git apply -R) + 원본 SHA 복원"},
        {"item": "UP 자가발전 prod 순환 편입", "target": str(KDB.relative_to(WS)),
         "sql": res["up_selfdev"]["apply_sql"], "applied": False,
         "why": "운영 상태표(GLOBAL/prod_markets) 변경 — 사용자 승인 필요",
         "rollback": res["up_selfdev"]["rollback_sql"]},
    ]
    C.jsave(OUT / "ops_precheck.json", res)
    print(json.dumps({k: res[k] for k in ("status", "pending_approval")}, ensure_ascii=False, indent=1)[:1500])
    print(json.dumps(res["sqlite_budget"]["overshoot_repro"], ensure_ascii=False, indent=1))
    print("GEN3 apply_check:", res["gen3"]["apply_check"].get("git apply --check"))
    print("SQLite apply_check:", res["sqlite"]["apply_check"].get("git apply --check"))
    print("UP:", res["up_selfdev"]["has_prod_markets_row"], res["up_selfdev"]["sandbox_test"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
