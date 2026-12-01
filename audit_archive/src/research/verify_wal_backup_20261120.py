#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_wal_backup_20261120.py — 30차 P0-B 검증: WAL **일관 복제본** 게시.

무엇을 증명하는가(GPT 30차 P0-B 지적 그대로)
  ① 파일 순차 복사(db→-wal→-shm)는 writer 와 겹치면 서로 다른 시점을 섞는다 — WAL 에만 있는
     커밋분은 본체 파일 복사로는 사라진다. `Connection.backup()` 복제본은 그 행을 보존한다.
  ② writer 가 계속 쓰는 동안 복제본을 만들어도: quick_check=ok, 외래키 위반 0, 중복 레코드 0,
     원본(읽기 트랜잭션 스냅숏)과 행수·min/max 워터마크·데이터 해시·스키마 해시가 1:1 일치,
     페이지수×페이지크기 = 파일 바이트.
  ③ 결함이 있으면 **이전 복제본을 그대로 두고** hold 로 실패한다(안전 실패). manifest 도 덮지 않는다.
  ④ 읽는 쪽(resolve_reader)은 완성·신선한 복제본만 고르고, 아니면 원본으로 폴백한다.
  ⑤ 증분 동기화(sync)는 새 행만 옮기고 종목별 행수 불일치를 스스로 고친다.

사용: python3 research/verify_wal_backup_20261120.py
"""
from __future__ import annotations

import hashlib
import json
import multiprocessing as mp
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import wal_replica as W  # noqa: E402

UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"


def _sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def build_wal_db(path: Path, rows: int = 200):
    if path.exists():
        path.unlink()
    c = sqlite3.connect(str(path))
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("CREATE TABLE candles_1m(market TEXT NOT NULL, ts_utc TEXT NOT NULL,"
              " open REAL, high REAL, low REAL, close REAL, volume REAL,"
              " PRIMARY KEY(market, ts_utc))")
    c.executemany("INSERT INTO candles_1m VALUES(?,?,?,?,?,?,?)",
                  [("KRW-BTC", "2026-11-20T00:%02d:%02d" % (i // 60, i % 60),
                    100.0 + i, 101.0 + i, 99.0 + i, 100.5 + i, 1.0) for i in range(rows)])
    c.execute("CREATE TABLE fetch_log(market TEXT PRIMARY KEY, status TEXT, last_fetched_at TEXT)")
    c.execute("INSERT INTO fetch_log VALUES('KRW-BTC','ok','2026-11-20T00:00:00')")
    c.commit()
    return c


def writer(path: str, seconds: float, q, market="KRW-ETH"):
    """복제 도중 계속 INSERT 하는 writer — 단일 시점 일관성 스트레스."""
    c = sqlite3.connect(path, timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    q.put("started")
    t0 = time.time()
    n = 0
    while time.time() - t0 < seconds:
        rows = [("KRW-ETH", "2026-11-20T01:%02d:%02d" % (n // 60, n % 60),
                 200.0 + n, 201.0 + n, 199.0 + n, 200.5 + n, 2.0)]
        c.executemany("INSERT OR IGNORE INTO candles_1m VALUES(?,?,?,?,?,?,?)", rows)
        c.commit()
        n += 1
        time.sleep(0.01)
    c.close()
    q.put(n)


def main():
    out = {"ok": True, "cases": {}}
    tmp = Path(WS / "tmp" / "wal_verify")
    if tmp.exists():
        shutil.rmtree(tmp)
    tmp.mkdir(parents=True, exist_ok=True)
    ctx = mp.get_context("spawn")

    # ── ① WAL 에만 있는 커밋분: 파일 복사(옛 방식)는 잃고, backup 복제본은 보존한다.
    live = tmp / "case1" / "live.db"
    live.parent.mkdir(parents=True, exist_ok=True)
    c = build_wal_db(live, rows=200)
    # 아직 체크포인트하지 않은 상태에서 본체 파일만 복사(옛 safe_ro 방식의 최악 경우)
    naive = tmp / "case1" / "naive_copy.db"
    shutil.copyfile(live, naive)
    c2 = sqlite3.connect(str(naive))
    try:
        naive_rows = c2.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    except sqlite3.Error as exc:
        naive_rows = "error:%s" % type(exc).__name__
    c2.close()
    man1 = W.publish(live, tmp / "case1" / "live.replica.db", deep=True)
    rc = sqlite3.connect("file:%s?mode=ro" % (tmp / "case1" / "live.replica.db"), uri=True)
    rep_rows = rc.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    rc.close()
    wal_exists = Path(str(live) + "-wal").exists()
    out["cases"]["wal_only_commits"] = {
        "source_rows": c.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0],
        "wal_present": wal_exists, "naive_file_copy_rows": naive_rows,
        "replica_rows": rep_rows, "manifest_status": man1["status"],
        "quick_check": man1["checks"]["quick_check"],
        "foreign_key_check": man1["checks"]["foreign_key_check"],
        "duplicate_rows": man1["checks"]["duplicate_rows"],
        "data_hash_equal": man1["checks"]["data_hash_equal"],
        "bytes_equal_pages": man1["checks"]["bytes_equal_pages"],
        "journal_mode": man1["journal_mode"],
    }
    if not (man1["status"] == "ok" and rep_rows == 200
            and man1["checks"]["quick_check"] == "ok"
            and man1["checks"]["data_hash_equal"] and man1["checks"]["bytes_equal_pages"]):
        out["ok"] = False
    c.close()

    # ── ② writer 가 계속 쓰는 동안 복제 — 일관성·중복 0·해시 일치
    live2 = tmp / "case2" / "live.db"
    live2.parent.mkdir(parents=True, exist_ok=True)
    c = build_wal_db(live2, rows=500)
    c.commit()
    c.close()
    q = ctx.Queue()
    p = ctx.Process(target=writer, args=(str(live2), 4.0, q))
    p.start()
    q.get(timeout=10)
    t0 = time.time()
    man2 = W.publish(live2, tmp / "case2" / "live.replica.db", deep=True, attempts=2)
    secs = round(time.time() - t0, 2)
    inserted = q.get(timeout=20)
    p.join(timeout=10)
    rep2 = tmp / "case2" / "live.replica.db"
    rc = sqlite3.connect("file:%s?mode=ro" % rep2, uri=True)
    rr = rc.execute("SELECT COUNT(*), MIN(ts_utc), MAX(ts_utc) FROM candles_1m").fetchone()
    rc.close()
    out["cases"]["writer_during_backup"] = {
        "writer_rows": inserted, "seconds": secs, "status": man2["status"],
        "replica": dict(rows=rr[0], min_ts=rr[1], max_ts=rr[2]),
        "manifest_watermark": man2["watermark"],
        "checks": man2["checks"], "defects": man2["defects"],
    }
    if not (man2["status"] == "ok" and man2["checks"]["duplicate_rows"] == 0
            and man2["checks"]["data_hash_equal"] and man2["checks"]["quick_check"] == "ok"
            and man2["watermark"]["rows"] == rr[0]
            and str(man2["watermark"]["max_ts"]) == str(rr[2])):
        out["ok"] = False

    # ── ③ 결함 주입 → hold, 이전 복제본·manifest 보존
    dst3 = tmp / "case3" / "live.replica.db"
    dst3.parent.mkdir(parents=True, exist_ok=True)
    live3 = tmp / "case3" / "live.db"
    c = build_wal_db(live3, rows=50)
    c.close()
    good = W.publish(live3, dst3, deep=True)
    good_sha = _sha(dst3)
    good_man = W.read_manifest(tmp / "case3" / "live.db")
    orig_checks = W._replica_checks

    def broken(rep_path, table, deep=False):
        d = orig_checks(rep_path, table, deep=deep)
        d["quick_check"] = "*** in test: page 3: broken ***"
        return d

    W._replica_checks = broken
    try:
        bad = W.publish(live3, dst3, deep=True, attempts=2)
    finally:
        W._replica_checks = orig_checks
    kept_sha = _sha(dst3)
    man_after = W.read_manifest(tmp / "case3" / "live.db")
    hold_name = (tmp / "case3" / "live.db").with_name("live.db.replica.hold.json")
    out["cases"]["defect_hold"] = {
        "good_status": good["status"], "bad_status": bad["status"],
        "bad_defects": bad.get("defects"),
        "replica_bytes_unchanged": good_sha == kept_sha,
        "manifest_kept_ok": (man_after or {}).get("generated_at") == (good_man or {}).get("generated_at"),
        "hold_file": hold_name.exists(),
        "reader_falls_back": str(W.resolve_reader(tmp / "case3" / "live.db")[0].name),
    }
    if not (good["status"] == "ok" and bad["status"] == "hold" and good_sha == kept_sha
            and man_after and man_after.get("status") == "ok" and hold_name.exists()):
        out["ok"] = False

    # ── ④ resolve_reader: 정상=복제본, 오래됨/크기 불일치=원본
    live4 = tmp / "case4" / "live.db"
    live4.parent.mkdir(parents=True, exist_ok=True)
    c = build_wal_db(live4, rows=10)
    c.close()
    W.publish(live4, tmp / "case4" / "live.replica.db", deep=True)
    r1 = W.resolve_reader(live4)
    stale = W.resolve_reader(live4, now=time.time() + 10_000)
    # 크기 불일치
    manp = W.manifest_path(live4)
    mm = json.loads(manp.read_text())
    mm["replica"]["bytes"] = int(mm["replica"]["bytes"]) + 4096
    manp.write_text(json.dumps(mm))
    r3 = W.resolve_reader(live4)
    out["cases"]["resolve_reader"] = {
        "fresh": [r1[0].name, r1[1].get("reason")],
        "stale": [stale[0].name, stale[1].get("reason")],
        "size_mismatch": [r3[0].name, r3[1].get("reason")],
        "looks_like_replica_file": Path(r1[0]).name.endswith(".replica.db"),
    }
    if not (r1[0].name.endswith(".replica.db") and stale[0].name == "live.db"
            and r3[0].name == "live.db"):
        out["ok"] = False

    # ── ⑤ 증분 sync: 새 행 반영 + 종목 손상 자동 복구
    live5 = tmp / "case5" / "live.db"
    live5.parent.mkdir(parents=True, exist_ok=True)
    c = build_wal_db(live5, rows=100)
    c.commit()
    c.close()
    seed = W.publish(live5, tmp / "case5" / "live.replica.db", deep=True)
    c = sqlite3.connect(str(live5))
    c.executemany("INSERT INTO candles_1m VALUES(?,?,?,?,?,?,?)",
                  [("KRW-BTC", "2026-11-20T02:%02d:%02d" % (i // 60, i % 60), 1, 2, 0.5, 1.5, 9.0)
                   for i in range(30)])
    c.commit()
    c.close()
    s1 = W.sync(live5, tmp / "case5" / "live.replica.db", budget_s=10, verify="full")
    # 복제본 한 종목을 일부러 손상(과거 시각 백필 누락 상황 재현) → 다음 sync 가 고치는지
    rep5 = sqlite3.connect(str(tmp / "case5" / "live.replica.db"))
    rep5.execute("DELETE FROM candles_1m WHERE market='KRW-BTC' AND ts_utc LIKE '2026-11-20T00:0%'")
    rep5.commit()
    rep5.close()
    s2 = W.sync(live5, tmp / "case5" / "live.replica.db", budget_s=10, verify="sample")
    out["cases"]["incremental_sync"] = {
        "seed_status": seed["status"], "sync1": dict(status=s1["status"], inserted=s1["checks"]["rows_inserted"],
                                                     watermark=s1["watermark"], defects=s1["defects"]),
        "sync2_repair": dict(status=s2["status"], repaired=s2["checks"].get("repaired_markets"),
                             repaired_count=s2["checks"].get("repaired_count"),
                             defects=s2["defects"]),
        "sync2_max_ts": (s2.get("watermark") or {}).get("max_ts"),
    }
    rep5 = sqlite3.connect("file:%s?mode=ro" % (tmp / "case5" / "live.replica.db"), uri=True)
    n5 = rep5.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    mx5 = rep5.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
    rep5.close()
    src5 = sqlite3.connect(str(live5))
    n5s = src5.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    src5.close()
    out["cases"]["incremental_sync"]["rows"] = {"replica": n5, "source": n5s, "max_ts": mx5}
    if not (s1["status"] == "ok" and s2["status"] == "ok" and n5 == n5s
            and str(mx5) == "2026-11-20T02:00:29"):
        out["ok"] = False

    # ── ⑦ 재씨앗(전체 backup) 실패 — 이전 복제본을 깨지 않는가 (31차 P0-5)
    live7 = tmp / "case7" / "live.db"
    live7.parent.mkdir(parents=True, exist_ok=True)
    c = build_wal_db(live7, rows=60)
    c.close()
    dst7 = tmp / "case7" / "live.replica.db"
    seed7 = W.publish(live7, dst7, deep=True)
    good7_sha = _sha(dst7)
    good7_man = W.read_manifest(live7) or {}
    # 재씨앗을 시도할 원본을 일부러 깨뜨린다(디스크 오류·부분 복사 상황 재현)
    live7_bad = tmp / "case7" / "live_bad.db"
    live7_bad.write_bytes(b"this is not a sqlite database" * 64)
    bad7 = W.publish(live7_bad, dst7, attempts=2)
    kept7_sha = _sha(dst7)
    man7_after = W.read_manifest(live7) or {}
    hold7 = tmp / "case7" / "live.db.replica.hold.json"
    reader7 = W.resolve_reader(live7, max_age_s=3600)
    # 원본이 정상으로 돌아오면 다시 씨앗이 성공해야 한다
    c = build_wal_db(live7, rows=90)
    c.close()
    reseed7 = W.publish(live7, dst7, deep=True)
    out["cases"]["reseed_failure"] = {
        "seed_status": seed7["status"], "bad_status": bad7["status"],
        "bad_defects": bad7.get("defects"),
        "replica_bytes_unchanged": good7_sha == kept7_sha,
        "manifest_kept_ok": (man7_after.get("generated_at") == good7_man.get("generated_at")
                             and man7_after.get("status") == "ok"),
        "hold_file": hold7.exists(),
        "reader_after_failure": [Path(reader7[0]).name, reader7[1].get("reason")],
        "reseed_after_repair": reseed7["status"],
        "reseed_rows": (reseed7.get("watermark") or {}).get("rows"),
    }
    if not (seed7["status"] == "ok" and bad7["status"] == "hold" and good7_sha == kept7_sha
            and man7_after.get("status") == "ok" and hold7.exists()
            and Path(reader7[0]).name.endswith(".replica.db") and reseed7["status"] == "ok"):
        out["ok"] = False

    # ── ⑧ 컷오프 게이트 — 지연 초과면 복제본 중지·원본 폴백, 복구되면 다시 복제본 (31차 P0-5)
    live8 = tmp / "case8" / "live.db"
    live8.parent.mkdir(parents=True, exist_ok=True)
    c = build_wal_db(live8, rows=100)
    c.close()
    dst8 = tmp / "case8" / "live.replica.db"
    seed8 = W.publish(live8, dst8, deep=False)
    ok_cut = W.cutoff_compare(live8, dst8)
    ok_gate = W.cutoff_gate(ok_cut)
    # 원본에만 새 봉을 30분 더 넣는다 → 복제본이 뒤처진 상태(재동기화 전)
    c = sqlite3.connect(str(live8))
    c.executemany("INSERT INTO candles_1m VALUES(?,?,?,?,?,?,?)",
                  [("KRW-BTC", "2026-11-20T03:%02d:00" % i, 1, 1, 1, 1, 1) for i in range(5)])
    c.commit()
    c.close()
    lag_cut = W.cutoff_compare(live8, dst8, max_lag_sec=60, max_symbol_lag_sec=60)
    lag_gate = W.cutoff_gate(lag_cut, max_lag_sec=60, max_symbol_lag_sec=60)
    # 임계값 초과 상태의 게이트를 manifest 에 기록하고 읽기 경로가 원본으로 폴백하는지 확인
    manp8 = W.manifest_path(live8)
    m8 = json.loads(manp8.read_text())
    m8["cutoff"] = lag_cut
    m8["cutoff_gate"] = lag_gate
    manp8.write_text(json.dumps(m8))
    paused_reader = W.resolve_reader(live8, max_age_s=3600)
    sync8 = W.sync(live8, dst8, budget_s=10, verify="sample")
    back_reader = W.resolve_reader(live8, max_age_s=3600)
    out["cases"]["cutoff_gate"] = {
        "seed_status": seed8["status"],
        "ok_cutoff": dict(verdict=ok_cut.get("verdict"), lag=ok_cut.get("watermark_lag_sec"),
                          rows_delta=ok_cut.get("rows_delta"), symbols=ok_cut.get("symbols_compared"),
                          schema_equal=ok_cut.get("schema_version_equal"), gate=ok_gate.get("state")),
        "lag_cutoff": dict(verdict=lag_cut.get("verdict"), lag=lag_cut.get("watermark_lag_sec"),
                           sector_lag=lag_cut.get("max_symbol_lag_sec"), gate=lag_gate.get("state"),
                           reason=lag_gate.get("reason"), eval=lag_gate.get("signal_evaluation")),
        "paused_reader": [Path(paused_reader[0]).name, paused_reader[1].get("reason")],
        "sync_status": sync8.get("status"),
        "after_sync_gate": (sync8.get("cutoff_gate") or {}).get("state"),
        "after_sync_cutoff": (sync8.get("cutoff") or {}).get("verdict"),
        "reader_after_sync": [Path(back_reader[0]).name, back_reader[1].get("reason")],
    }
    if not (ok_gate.get("state") == "open" and lag_gate.get("state") == "pause"
            and Path(paused_reader[0]).name == "live.db"
            and "cutoff_gate_pause" in str(paused_reader[1].get("reason"))
            and (sync8.get("cutoff_gate") or {}).get("state") == "open"
            and Path(back_reader[0]).name.endswith(".replica.db")):
        out["ok"] = False

    # ── ⑥ 운영 DB: 복제본이 원본과 같은 행수를 읽는가(light — 242MB quick_check 는 콜드에서 100초)
    if UP_DB.exists():
        before = W.read_manifest(UP_DB) or {}
        man6 = W.publish(UP_DB, deep=False, attempts=1)
        path6, info6 = W.resolve_reader(UP_DB, max_age_s=3600)
        src = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
        srows = src.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        smax = src.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
        src.close()
        out["cases"]["live_upbit"] = {
            "publish_status": man6["status"], "seconds": man6["seconds"],
            "checks": man6["checks"], "defects": man6["defects"],
            "watermark": man6["watermark"], "source_rows_now": srows, "source_max_now": smax,
            "reader_used": path6.name, "reader_reason": info6.get("reason"),
            "previous_manifest_at": before.get("generated_at"),
        }
        if not (man6["status"] == "ok" and path6.name.endswith(".replica.db")):
            out["ok"] = False
    else:
        out["cases"]["live_upbit"] = {"missing": str(UP_DB)}
        out["ok"] = False

    print(json.dumps(out, ensure_ascii=False, indent=1))
    (WS / "research" / "verify_wal_backup_20261120.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    shutil.rmtree(tmp, ignore_errors=True)
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
