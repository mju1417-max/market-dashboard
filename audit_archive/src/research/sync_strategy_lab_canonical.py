#!/usr/bin/env python3
"""research/sync_strategy_lab_canonical.py — 랩 KR 청크 → `research/strategy_lab_KR.json` 정본 동기화.

하는 일 (제30차 P0-A 작업 2)
  1. 기존 정본의 SHA-256·수정시각·구 규약을 `research/archive/` 에 먼저 보존한다(versioned archive).
  2. `scheduled-actions/🇰🇷-한국장-일간-재탐색/state/` 의 KR 세션 청크(8/8)를 **원장(ledger)** 으로 검증한다:
     완결성 · experiment_id · data_cutoff · feature_version · cost · session_basis · 후보 합계 · 규약 버전.
  3. 검증을 통과했을 때만 같은 파일시스템 임시파일에 쓰고 `fsync` → `os.replace` 로 **원자적 교체**한다.
  4. 재독해 해시·세션 수(8/8)·후보 수가 일치하는지 확인한다. 하나라도 어긋나면 **기존 정본을 되돌린다**.
  5. 구판 OOS 와 신판 OOS 의 단순 성능 비교는 하지 않는다 — `protocol_version` 변경 사실만 원장에 남긴다.

사용
  python3 research/sync_strategy_lab_canonical.py            # 검증 + 동기화
  python3 research/sync_strategy_lab_canonical.py --dry-run  # 검증만
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
STATE = WS / "scheduled-actions" / "🇰🇷-한국장-일간-재탐색" / "state"
CANON = RES / "strategy_lab_KR.json"
ARCHIVE = RES / "archive"
LEDGER = RES / "reports" / "strategy_lab_KR_sync_ledger_20261120.json"

sys.path.insert(0, str(RES))
import lab_protocol                                    # noqa: E402


def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def atomic_write(path, data: bytes):
    p = Path(path)
    tmp = p.with_name(p.name + ".tmp%d" % os.getpid())
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, p)


def describe(path):
    d = json.loads(Path(path).read_text(encoding="utf-8"))
    prov = d.get("provenance") or {}
    return dict(path=str(path), sha256=sha(path), size=Path(path).stat().st_size,
                mtime=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(Path(path).stat().st_mtime)),
                market=d.get("market"), nd=len(d.get("meta", {}).get("days") or []),
                days=d.get("meta", {}).get("days"), n_candidates=d.get("n_candidates"),
                complete=d.get("complete"), has_provenance=bool(prov),
                experiment_id=prov.get("experiment_id"), data_cutoff=prov.get("data_cutoff"),
                feature_version=prov.get("feature_version"), cooldown_scope=prov.get("cooldown_scope"),
                protocol_version=lab_protocol.of(prov))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", default=str(STATE))
    ap.add_argument("--canonical", default=str(CANON))
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    state = Path(a.state)
    canon = Path(a.canonical)
    checks = []

    def ck(name, ok, detail=""):
        checks.append(dict(check=name, ok=bool(ok), detail=str(detail)[:300]))

    src_path = state / "strategy_lab_KR.json"
    if not src_path.exists():
        print(json.dumps(dict(error="state 산출물 없음: %s" % src_path), ensure_ascii=False))
        return 2
    src = json.loads(src_path.read_text(encoding="utf-8"))
    prov = src.get("provenance") or {}
    eid = prov.get("experiment_id")
    ck("state_complete", src.get("complete") is True and prov.get("complete") is True,
       "complete=%s prov=%s" % (src.get("complete"), prov.get("complete")))
    ck("state_experiment", bool(eid), eid)
    ck("state_data_cutoff", bool(prov.get("data_cutoff")), prov.get("data_cutoff"))

    # ── 세션 청크 원장 ──
    chunk_dir = state / "lab_chunks" / "KR" / str(eid)
    manifests = sorted(chunk_dir.glob("sess_*.npz.json"))
    ck("chunk_dir", chunk_dir.exists() and len(manifests) == len(src.get("meta", {}).get("days") or []),
       "%s · manifest %d개 / 세션 %s" % (chunk_dir, len(manifests), len(src.get("meta", {}).get("days") or [])))
    n_sum, days_seen, bad = 0, [], []
    for mf in manifests:
        m = json.loads(mf.read_text(encoding="utf-8"))
        n_sum += int(m.get("n_candidates") or 0)
        days_seen.append(m.get("day"))
        for k, v in (("experiment_id", eid), ("data_cutoff", prov.get("data_cutoff")),
                     ("feature_version", prov.get("feature_version"))):
            if m.get(k) != v:
                bad.append((mf.name, k, m.get(k), v))
        if float((m.get("session_basis") or {}).get("cost") or -1) != float(src.get("cost")):
            bad.append((mf.name, "cost", (m.get("session_basis") or {}).get("cost"), src.get("cost")))
        if (m.get("session_basis") or {}) != (prov.get("session_basis") or {}):
            bad.append((mf.name, "session_basis", "다름", "동일해야 함"))
        if (mf.with_name(mf.name.replace(".json", ""))).exists() is False:
            bad.append((mf.name, "npz", "없음", ""))
    ck("chunk_manifests_consistent", not bad, bad[:4])
    ck("chunk_days_match", sorted(days_seen) == sorted(src.get("meta", {}).get("days") or []),
       "%s vs %s" % (days_seen, src.get("meta", {}).get("days")))
    ck("candidate_sum", n_sum == int(src.get("n_candidates") or -1) and n_sum == 1344187,
       "manifest 합 %s / 파일 %s" % (n_sum, src.get("n_candidates")))
    ck("session_count_8", len(manifests) == 8 and len(src.get("meta", {}).get("days") or []) == 8,
       "%d manifest / %d 세션" % (len(manifests), len(src.get("meta", {}).get("days") or [])))
    ck("provenance_completeness", prov.get("completeness") == "%d/%d" % (len(manifests), len(manifests)),
       prov.get("completeness"))
    ck("cooldown_scope_session", prov.get("cooldown_scope") == "session", prov.get("cooldown_scope"))

    new = json.loads(json.dumps(src))          # 원본 보존(사본을 고친다)
    new["provenance"] = lab_protocol.stamp(new.get("provenance"))
    ck("protocol_version", new["provenance"].get("protocol_version") == lab_protocol.PROTOCOL_VERSION,
       new["provenance"].get("protocol_version"))

    # ── 구 정본 아카이브 ──
    archive_item = None
    if canon.exists():
        old = describe(canon)
        ARCHIVE.mkdir(parents=True, exist_ok=True)
        tag = "%s_%s" % (old["sha256"][:8], time.strftime("%Y%m%d_%H%M%S",
                                                          time.localtime(os.path.getmtime(canon))))
        dst = ARCHIVE / ("strategy_lab_KR.%s.json" % tag)
        if not dst.exists():
            shutil.copy2(canon, dst)
        manifest = ARCHIVE / ("strategy_lab_KR.%s.archive.json" % tag)
        atomic_write(manifest, json.dumps(dict(
            archived_at=time.strftime("%Y-%m-%d %H:%M:%S"), original=old,
            reason="제30차 P0-A: 정본 동기화 전 구 규약 보존",
            old_convention=dict(has_provenance=old["has_provenance"],
                                protocol_version=lab_protocol.of({}),
                                cooldown_scope=None, nd=old["nd"],
                                n_candidates=old["n_candidates"]),
            note="구 정본은 provenance·protocol_version 이 없다(전역 쿨다운 시절 산출물). "
                 "이 파일과 신 정본의 OOS 성능을 직접 비교하지 않는다."), ensure_ascii=False, indent=1).encode())
        archive_item = dict(copy=str(dst), manifest=str(manifest), original=old)
        ck("archive_old_canonical", dst.exists() and sha(dst) == old["sha256"], "%s (%s)" % (dst.name, old["sha256"][:12]))
    else:
        ck("archive_old_canonical", True, "구 정본 없음(첫 동기화)")

    all_ok = all(c["ok"] for c in checks)
    ledger = dict(at=time.strftime("%Y-%m-%d %H:%M:%S"),
                  source=describe(src_path), canonical_before=describe(canon) if canon.exists() else None,
                  checks=checks, ok=all_ok, archive=archive_item,
                  protocol_version=lab_protocol.PROTOCOL_VERSION,
                  protocol_change=dict(
                      from_="lab_protocol_v1_global_cooldown", to=lab_protocol.PROTOCOL_VERSION,
                      description=lab_protocol.DESCRIPTION,
                      policy="구판 OOS vs 신판 OOS 단순 성능 비교 금지"),
                  n_candidates=n_sum, sessions=len(manifests))
    if not all_ok:
        LEDGER.parent.mkdir(parents=True, exist_ok=True)
        atomic_write(LEDGER, json.dumps(ledger, ensure_ascii=False, indent=1).encode())
        print(json.dumps(dict(ok=False, failed=[c for c in checks if not c["ok"]],
                              ledger=str(LEDGER)), ensure_ascii=False, indent=1))
        return 2
    if a.dry_run:
        ledger["dry_run"] = True
        atomic_write(LEDGER, json.dumps(ledger, ensure_ascii=False, indent=1).encode())
        print(json.dumps(dict(ok=True, dry_run=True, checks=len(checks), ledger=str(LEDGER)),
                         ensure_ascii=False))
        return 0

    # ── 원자적 교체 + 재독 검증(실패 시 기존 정본 복구) ──
    backup = None
    if canon.exists():
        backup = canon.with_name(canon.name + ".before_sync")
        shutil.copy2(canon, backup)
    data = json.dumps(new, ensure_ascii=False, indent=1).encode()
    new_hash = hashlib.sha256(data).hexdigest()
    atomic_write(canon, data)
    back = json.loads(canon.read_text(encoding="utf-8"))
    redo = dict(sha256=sha(canon), nd=len(back.get("meta", {}).get("days") or []),
                n_candidates=back.get("n_candidates"), complete=back.get("complete"),
                prov_complete=(back.get("provenance") or {}).get("complete"),
                completeness=(back.get("provenance") or {}).get("completeness"),
                protocol_version=(back.get("provenance") or {}).get("protocol_version"))
    ok_redo = (redo["sha256"] == new_hash and redo["nd"] == 8 and redo["n_candidates"] == n_sum
               and redo["complete"] is True and redo["completeness"] == "8/8"
               and redo["protocol_version"] == lab_protocol.PROTOCOL_VERSION)
    checks.append(dict(check="reread_after_replace", ok=ok_redo, detail=redo))
    if not ok_redo:
        if backup and backup.exists():
            shutil.copy2(backup, canon)
        ledger["checks"] = checks
        ledger["ok"] = False
        atomic_write(LEDGER, json.dumps(ledger, ensure_ascii=False, indent=1).encode())
        print(json.dumps(dict(ok=False, restored_from_backup=True, reread=redo), ensure_ascii=False))
        return 2
    ledger["checks"] = checks
    ledger["canonical_after"] = redo
    ledger["ok"] = True
    atomic_write(LEDGER, json.dumps(ledger, ensure_ascii=False, indent=1).encode())
    print(json.dumps(dict(ok=True, canonical=str(canon), sha256=new_hash[:16], sessions=redo["nd"],
                          n_candidates=redo["n_candidates"], protocol_version=redo["protocol_version"],
                          ledger=str(LEDGER), rerun_check="8/8 · 해시 일치"), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
