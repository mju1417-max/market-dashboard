#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""95차 #20250 4항 보강 — `monitor_research_20261120.py` 에 **중간 행 삭제 감시**를 넣는다.

배경
  · 기존 무효화는 ① DB 교체(inode/device) ② 크기 감소 ③ rowid 감소 ④ mtime 역행만 본다.
  · SQLite 에서 **중간 rowid 를 DELETE** 하면 `MAX(rowid)` 도 파일 크기도 그대로일 수 있다
    (프리리스트로 페이지가 남는다). 그러면 검증된 COUNT(*) 가 조용히 틀린 값이 된다.
  · 새 지표(전부 싸다):
      - `PRAGMA freelist_count` 증가 (묶음 삭제로 페이지가 비면 증가)
      - `PRAGMA page_count` 감소
      - **고정 표본 종목 지문**: 검증 시점의 표본 종목별 (행수, ts 합, 최대 ts) 를 저장하고,
        이후 같은 상한(ts<=검증 최대) 으로 다시 재서 하나라도 다르면 무효화.
        → 신규 봉(상한 초과)은 지문에 영향이 없어 오탐이 없다.
      - 파일 헤더 change counter(오프셋 24)·schema cookie(40) 기록(감사용)

경계
  · 이 스크립트는 `monitor_research_20261120.py` 를 **텍스트 치환**으로 고친다. 백업을 먼저 남긴다.
"""
from __future__ import annotations

import hashlib
import json
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
TARGET = WS / "research" / "monitor_research_20261120.py"
BACKUP_DIR = WS / "research" / "backups_95th"

NEW_FUNCS = '''
# ── 95차 #20250 4항: 중간 행 삭제 감시(O(1) 지표 + 고정 표본 지문) ────────────────
SAMPLE_KEYS_N = int(os.environ.get("MR_SAMPLE_KEYS_N") or 48)
SAMPLE_BUDGET_S = float(os.environ.get("MR_SAMPLE_BUDGET_S") or 1.5)


def _sample_key_col(conn):
    """표본 키 열 — symbol 우선, 없으면 market(테스트·구형 DB)."""
    try:
        cols = [r[1] for r in conn.execute("PRAGMA table_info(candles_1m)")]
    except sqlite3.Error:
        return None
    for c in ("symbol", "market"):
        if c in cols:
            return c
    return None


def _tripwire_metrics(conn, p):
    """파일·페이지 수준 O(1) 지표. 중간 삭제로 페이지가 비면 freelist 가 늘어난다."""
    out = {}
    for name, q in (("page_count", "PRAGMA page_count"),
                    ("freelist_count", "PRAGMA freelist_count"),
                    ("page_size", "PRAGMA page_size")):
        try:
            out[name] = int(conn.execute(q).fetchone()[0])
        except (sqlite3.Error, TypeError) as exc:
            out[name + "_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:60])
    try:
        with open(p, "rb") as f:
            h = f.read(100)
        if len(h) >= 100:
            out["file_change_counter"] = int.from_bytes(h[24:28], "big")
            out["schema_cookie"] = int.from_bytes(h[40:44], "big")
    except OSError as exc:
        out["header_error"] = type(exc).__name__
    return out


def _sample_spec(conn, n=SAMPLE_KEYS_N):
    """검증 시점 표본: 종목을 정렬해 고르게 n개 뽑고 종목별 (행수, ts합, 최대 ts) 를 저장."""
    col = _sample_key_col(conn)
    if not col:
        return {}, None
    try:
        keys = [r[0] for r in conn.execute(
            "SELECT DISTINCT %s FROM candles_1m ORDER BY %s" % (col, col))]
    except sqlite3.Error:
        return {}, col
    if not keys:
        return {}, col
    step = max(1, len(keys) // n)
    picked = keys[::step][:n]
    spec = {}
    for k in picked:
        try:
            cnt, sm, mx = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(ts_utc),0), MAX(ts_utc) FROM candles_1m WHERE %s=?"
                % col, (k,)).fetchone()
        except sqlite3.Error:
            continue
        spec[str(k)] = {"n": int(cnt), "sum": int(sm or 0), "max": mx}
    return spec, col


def _sample_compare(conn, col, spec, budget_s=SAMPLE_BUDGET_S):
    """표본 종목을 **검증 시점 상한(ts<=max)** 으로 다시 잰다 — 신규 봉은 영향이 없다."""
    if not spec or not col:
        return None, {"checked": 0, "skipped": "no_sample"}
    t0 = time.monotonic()
    checked, mismatch, partial = 0, [], False
    for k, v in spec.items():
        if v.get("max") is None:
            continue
        if time.monotonic() - t0 > budget_s:
            partial = True
            break
        try:
            cnt, sm, mx = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(ts_utc),0), MAX(ts_utc) FROM candles_1m "
                "WHERE %s=? AND ts_utc<=?" % col, (k, v.get("max"))).fetchone()
        except sqlite3.Error as exc:
            return None, {"checked": checked, "error": "%s: %s" % (type(exc).__name__, str(exc)[:80])}
        checked += 1
        if int(cnt) != int(v["n"]) or int(sm or 0) != int(v["sum"]):
            mismatch.append({"key": k, "n_before": int(v["n"]), "n_now": int(cnt),
                             "sum_before": int(v["sum"]), "sum_now": int(sm or 0)})
    detail = {"checked": checked, "of": len(spec), "partial": partial,
              "seconds": round(time.monotonic() - t0, 3)}
    if mismatch:
        detail["mismatch"] = mismatch[:5]
        detail["mismatch_n"] = len(mismatch)
        return "sample_mismatch", detail
    return None, detail


def _middle_delete_scan(conn, mkt, ver):
    """중간 행 삭제 감시 — (reason, detail) 또는 (None, 관측 요약).

    reason ∈ freelist_increased · page_count_decreased · sample_mismatch
    """
    p = DBS[mkt]
    now = _tripwire_metrics(conn, p)
    prev = (ver.get("tripwires") or {})
    obs = {"page_count": now.get("page_count"), "freelist_count": now.get("freelist_count"),
           "page_count_before": prev.get("page_count"),
           "freelist_before": prev.get("freelist_count")}
    if prev.get("freelist_count") is not None and now.get("freelist_count") is not None \\
            and now["freelist_count"] > prev["freelist_count"]:
        return "freelist_increased", dict(obs, note="페이지가 비었다 — 묶음 중간 삭제·VACUUM 흔적",
                                          pages_freed=now["freelist_count"] - prev["freelist_count"])
    if prev.get("page_count") is not None and now.get("page_count") is not None \\
            and now["page_count"] < prev["page_count"]:
        return "page_count_decreased", dict(obs, note="파일 페이지 수가 줄었다")
    col = ver.get("sample_col") or _sample_key_col(conn)
    reason, det = _sample_compare(conn, col, ver.get("sample") or {})
    obs["sample"] = det
    if reason:
        return reason, dict(obs, note="표본 종목의 (행수·ts합)이 검증 시점과 다르다 — 중간 행 삭제")
    return None, obs

'''

PATCH_ROWID = '''
    col = ver.get("sample_col") or _sample_key_col(conn)
    check = None
    if ver.get("tripwires") or ver.get("sample"):
        try:
            mreason, mdetail = _middle_delete_scan(conn, mkt, ver)
            meta["candle_count_middle_delete_guard"] = dict(
                method="tripwire(freelist/page_count)+sample_fingerprint",
                sample_keys=len(ver.get("sample") or {}), sample_col=col,
                detail=mdetail, detected=mreason)
            if mreason and not ver.get("invalidated_epoch"):
                check = dict(reason=mreason, detail=mdetail)
        except sqlite3.Error as exc:
            meta["candle_count_middle_delete_guard"] = {
                "method": "tripwire+sample", "error": "%s: %s" % (type(exc).__name__, str(exc)[:100])}
    if change is None:
        change = check
'''

PATCH_VERIFY = '''                t0 = time.monotonic()
                n_exact = int(conn.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0])'''


def main():
    src = TARGET.read_text(encoding="utf-8")
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    bak = BACKUP_DIR / ("monitor_research_20261120.py.pre_95th_%s" % ts)
    shutil.copy2(TARGET, bak)
    sha_before = hashlib.sha256(src.encode()).hexdigest()
    if "_middle_delete_scan" in src:
        print("already patched")
        return 0

    # 1) 새 함수 삽입: _rowid_count 정의 바로 앞
    anchor = "def _rowid_count(conn, mkt):"
    assert src.count(anchor) == 1, "anchor _rowid_count not unique"
    src = src.replace(anchor, NEW_FUNCS.strip("\n") + "\n\n\n" + anchor, 1)

    # 2) _rowid_count 안: 기존 rowid 감소 판정 뒤에 중간삭제 감시를 붙인다
    anchor2 = '''        if change is None and ver.get("rowid") is not None and rowid < int(ver["rowid"]):
            change = dict(reason="rowid_decreased",
                          detail={"rowid_before": int(ver["rowid"]), "rowid_now": rowid,
                                  "note": "행 삭제·VACUUM·재적재 — rowid 가 다시 매겨졌다"})
'''
    assert src.count(anchor2) == 1, "anchor rowid_decreased not unique"
    src = src.replace(anchor2, anchor2 + PATCH_ROWID, 1)

    # 3) verify_counts: 표본·트립와이어를 검증 기록에 남긴다
    anchor3 = '''                rec.update(count_exact=n_exact, count_sec=round(time.monotonic() - t0, 2),
                           equal=(n_exact == n_rowid), delta=n_exact - n_rowid,
                           read_mode=info.get("mode"))'''
    assert src.count(anchor3) == 1, "anchor verify_councd not unique"
    add3 = anchor3 + '''
                try:
                    rec["tripwires"] = _tripwire_metrics(conn, p)
                    rec["sample"], rec["sample_col"] = _sample_spec(conn)
                    rec["sample_n"] = len(rec["sample"])
                except sqlite3.Error as exc:
                    rec["tripwire_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:100])'''
    src = src.replace(anchor3, add3, 1)

    TARGET.write_text(src, encoding="utf-8")
    meta = {"at_kst": datetime.now(KST).isoformat(timespec="seconds"), "file": str(TARGET),
            "backup": str(bak), "sha256_before": sha_before,
            "sha256_after": hashlib.sha256(src.encode()).hexdigest(),
            "inserted": ["_tripwire_metrics", "_sample_spec", "_sample_compare",
                         "_middle_delete_scan", "_sample_key_col"],
            "hooked": ["_rowid_count(middle delete guard)", "verify_counts(tripwires+sample)"]}
    (BACKUP_DIR / ("p95_patch_%s.json" % ts)).write_text(
        json.dumps(meta, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(meta, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
