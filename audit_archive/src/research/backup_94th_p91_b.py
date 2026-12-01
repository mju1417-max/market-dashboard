#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""94차 #20171 3항·1항 — 수정 **전** 원본 복원(백업).

`backup_94th_p91.py`(2항 대상)와 같은 방식: 이번 작업에서 넣은 문자열을 역치환/절단해
`.pre_94th_20171` 사본을 만든다. 실패하면 그 파일은 쓰지 않고 사유를 남긴다.
"""
import json
import re
import shutil
from pathlib import Path

WS = Path("<WORKSPACE>")
OUT = WS / "research" / "backups_94th_p91"
OUT.mkdir(parents=True, exist_ok=True)
res = {}



def rev(rel, steps):
    src = WS / rel
    text = src.read_text(encoding="utf-8")
    log = []
    for kind, *args in steps:
        if kind == "cut":
            start, end = args
            i = text.find(start)
            if i < 0:
                res[rel] = dict(ok=False, reason="cut_start_not_found", detail=start[:100], done=log)
                return
            j = text.find(end, i)
            if j < 0:
                res[rel] = dict(ok=False, reason="cut_end_not_found", detail=end[:100], done=log)
                return
            text = text[:i] + text[j + len(end):]
            log.append("cut")
        elif kind == "insert":
            anchor, body = args
            if anchor not in text:
                res[rel] = dict(ok=False, reason="anchor_not_found", detail=anchor[:100], done=log)
                return
            text = text.replace(anchor, body + anchor, 1)
            log.append("insert")
        else:
            new, old = args
            if new not in text:
                res[rel] = dict(ok=False, reason="new_not_found", detail=new[:140], done=log)
                return
            text = text.replace(new, old, 1)
            log.append("replace")
    p = OUT / (src.name + ".pre_94th_20171")
    p.write_text(text, encoding="utf-8")
    shutil.copy2(src, OUT / (src.name + ".after_94th_20171"))
    res[rel] = dict(ok=True, pre=str(p.relative_to(WS)), steps=len(log))


MR_STEPS = [
    # ① 캐시 실패 기록 블록(상수 + 함수 5개) 제거
    ("cut", "# ── 94차 #20171 3항: research 캐시 **갱신 실패**를 상태·게시물에 남긴다",
     "def _read_dbfacts_verify() -> dict:"),
    # ② rowid/verify 블록 제거 후 원문 복원
    ("cut", "def _db_identity(p: Path) -> dict:", "    _write_dbfacts_verify(st)\n    return out\n"),
    ("insert", "def db_facts(mkt):", '''def _rowid_count(conn, mkt):
    """(n, meta) — O(1) MAX(rowid) 로 봉 수를 센다. exact 확인 기록이 있으면 그 값을 쓴다."""
    rowid = int(conn.execute("SELECT COALESCE(MAX(rowid),0) FROM candles_1m").fetchone()[0])
    ver = (_read_dbfacts_verify().get(mkt) or {})
    equal_at = ver.get("checked_at") or ver.get("verified_at")
    meta = {
        "candle_count_method": "rowid_max",
        "candle_count_query": "SELECT MAX(rowid) FROM candles_1m",
        "candle_count_verified_at": equal_at,
        "candle_count_verified_age_sec": (round(time.time() - float(ver["verified_epoch"]), 1)
                                          if ver.get("verified_epoch") else None),
        "candle_count_equals_count_star": ver.get("equal"),
        "candle_count_note": ("MAX(rowid) — 행 삭제가 없으면 COUNT(*)와 같다. "
                              "`--verify-counts` 일치 확인 시각·당시 rowid 를 함께 싣는다"),
        "rowid_max": rowid,
    }
    if ver.get("rowid") is not None and int(ver["rowid"]) == rowid and ver.get("count_exact") is not None:
        meta.update(candle_count_method="count_exact", candle_count_query="SELECT COUNT(*) FROM candles_1m",
                    candle_count_source="verified_snapshot")
        return int(ver["count_exact"]), meta
    if ver.get("equal") is False:
        meta["candle_count_note"] = ("MAX(rowid) ≠ COUNT(*) 로 확인된 이력이 있다 — 봉 수를 확정하지 않는다")
        return None, meta
    return rowid, meta


def verify_counts(verbose=True) -> dict:
    """오프라인 일회 확인 — 세 시장 COUNT(*) 와 MAX(rowid) 를 실제로 재고 state 에 남긴다.

    갱신 예산(18초) 밖에서만 돌린다. 이 결과가 있으면 db_facts 는 rowid_max 로 즉시 값을 내되
    '언제 COUNT(*) 와 일치했는지'를 게시물에 함께 싣는다.
    """
    st = _read_dbfacts_verify()
    out = {}
    for mkt, p in DBS.items():
        rec = {"db": p.name, "checked_at": iso(), "verified_epoch": time.time()}
        try:
            conn, info = safe_ro.open_ro(p, snap_dir=WS / "tmp" / "mr_snap",
                                         health_path=WS / "tmp" / "mr_health.json", label=mkt)
            try:
                t0 = time.monotonic()
                n_rowid = int(conn.execute("SELECT COALESCE(MAX(rowid),0) FROM candles_1m").fetchone()[0])
                rec["rowid"] = n_rowid
                rec["rowid_sec"] = round(time.monotonic() - t0, 2)
                t0 = time.monotonic()
                n_exact = int(conn.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0])
                rec.update(count_exact=n_exact, count_sec=round(time.monotonic() - t0, 2),
                           equal=(n_exact == n_rowid), delta=n_exact - n_rowid,
                           read_mode=info.get("mode"))
            finally:
                conn.close()
        except Exception as exc:                     # noqa: BLE001 — 확인 실패는 그대로 남긴다
            rec.update(count_exact=None, equal=None, error="%s: %s" % (type(exc).__name__, str(exc)[:160]))
        st[mkt] = rec
        out[mkt] = rec
        if verbose:
            print("[verify]", mkt, json.dumps(rec, ensure_ascii=False))
    _write_dbfacts_verify(st)
    return out


'''),
    # ③ _cc_prov 키 원복
    ("replace",
     '''    keys = ("candle_count_method", "candle_count_query", "candle_count_verified_at",
            "candle_count_verified_age_sec", "candle_count_equals_count_star", "candle_count_note",
            # 94차 #20171 3항: 참고값 라벨·무효화 사유·파일 신원을 게시물에 함께 싣는다.
            "candle_count_label", "candle_count_verified_invalidated",
            "candle_count_verified_invalidate_reason", "candle_count_verified_invalidated_at",
            "db_identity_now",
            "candle_window_method",''',
     '''    keys = ("candle_count_method", "candle_count_query", "candle_count_verified_at",
            "candle_count_verified_age_sec", "candle_count_equals_count_star", "candle_count_note",
            "candle_window_method",'''),
    # ④ build_and_save 원복 + _patch_cache_health 제거
    ("replace",
     '''    doc["cache_state"] = _cache_state(doc)
    doc["cache_health"] = cache_health()
    out = cache_path()''',
     '''    doc["cache_state"] = _cache_state(doc)
    out = cache_path()'''),
    ("cut", "    # 94차 #20171 3항: 파일을 쓴 **뒤** 캐시 나이를 다시 재어 파일 안의 블록을 맞춘다.",
     "    return h\n"),
    # ⑤ refresh_if_stale 원복
    ("replace",
     '''def refresh_if_stale(max_age_s: float = 420.0) -> dict:
    """캐시가 신선하면 그대로, 아니면 다시 만든다. 실패하면 마지막 캐시로 폴백한다.

    94차 #20171 3항: 시작에 `attempt` 를, 끝에 `ok` 를 남긴다. 실패(예외·timeout)하면
    `last_error`·`last_failed_at` 이 상태 파일에 남고, 게시 블록(`cache_health`)이
    직전 정상값의 나이(`stale_age_sec`)와 함께 보여준다.
    """
    age = cache_age_s()
    if age is not None and age < max_age_s:
        cached = load_cached()
        if cached:
            cached["_cache_age_s"] = round(age, 1)
            cached["cache_health"] = cache_health()
            return enrich(cached)
    mark_refresh_attempt("refresh")
    try:
        doc = build_and_save()
        mark_refresh_ok(doc, "refresh")
        doc["cache_health"] = cache_health()        # 방금 성공을 반영해 다시 싣는다
        return doc
    except BaseException as exc:            # noqa: BLE001 — 실패 사유를 먼저 남기고 폴백
        try:
            mark_refresh_fail(exc, "refresh")
        except Exception:
            pass
        cached = load_cached()
        if cached:
            cached["_rebuild_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
            cached["cache_health"] = cache_health()
            return enrich(cached)
        raise''',
     '''def refresh_if_stale(max_age_s: float = 420.0) -> dict:
    """캐시가 신선하면 그대로, 아니면 다시 만든다. 실패하면 마지막 캐시로 폴백한다."""
    age = cache_age_s()
    if age is not None and age < max_age_s:
        cached = load_cached()
        if cached:
            cached["_cache_age_s"] = round(age, 1)
            return enrich(cached)
    try:
        return build_and_save()
    except Exception as exc:
        cached = load_cached()
        if cached:
            cached["_rebuild_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
            return enrich(cached)
        raise'''),
    # ⑥ CLI 원복
    ("replace",
     '''    if a.verify_counts:
        verify_counts(invoked_by="cli:--verify-counts")
        raise SystemExit(0)
    if a.refresh:
        doc = refresh_if_stale(a.max_age)
    else:
        mark_refresh_attempt("rebuild")
        doc = build_and_save()
        mark_refresh_ok(doc, "rebuild")''',
     '''    if a.verify_counts:
        verify_counts()
        raise SystemExit(0)
    doc = refresh_if_stale(a.max_age) if a.refresh else build_and_save()'''),
]

CL_STEPS = [
    ("cut", "    # ── 94차 #20171 3항: research 캐시 갱신 **실패**를 게시물에 남긴다",
     '                                       "note": "캐시 상태 블록 생성 실패 — 게시는 계속한다"}\n'),
    ("cut", "    # ── 94차 #20171 1항: P91 전진 Shadow를 **분리 섹션**으로 싣는다.",
     "    return sec\n"),
]

P91B_STEPS = [
    ("replace", 'P91_LATEST = WS / "research" / "p91_shadow_latest.json"\n', ""),
    ("cut", "# ───────────────────────────────── 94차 #20171 1항: P91 전진 Shadow 분리 블록", "    return {\"lines\": lines, \"data\": {k: d.get(k) for k in (\"counts\", \"timing\", \"rule_arm\",\n                                                           \"achievable_arm\", \"criteria\")}}\n"),
]

DRG_STEPS = [
    ("replace",
     '                       ("up_research_91", "up_research_block"),\n'
     '                       ("p91_shadow_94", "p91_shadow_block"),\n'
     '                       ("autonomy_91", "autonomy_block")):',
     '                       ("up_research_91", "up_research_block"),\n'
     '                       ("autonomy_91", "autonomy_block")):'),
]

rev("research/monitor_research_20261120.py", MR_STEPS)
rev("research/collab_ledger.py", CL_STEPS)
rev("research/p91_blocks.py", P91B_STEPS)
rev("research/daily_report_generator.py", DRG_STEPS)
# 원본 자동 생성기·기존 파일 사본
for rel in ("research/p91_blocks.py",):
    pass
print(json.dumps(res, ensure_ascii=False, indent=1))
