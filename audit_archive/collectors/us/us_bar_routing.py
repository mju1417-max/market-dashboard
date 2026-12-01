#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/us_bar_routing.py — US 1분봉 '보관 창 밖 백필 → 아카이브 직행' 라우터 (제88차 마무리 2항).

배경
  US 는 2026-11-24 부터 라이브(최근 K ET 세션 + 종목별 최신 봉)와 아카이브 부품
  (`state/archive/us_1m_hist_*.db`)으로 나뉘어 있다. 수집기는 range=5d 로 밀린 종목을
  백필하는데, 그 응답에는 **보관 창보다 오래된 봉**이 섞인다. 종전에는 그것도 라이브에 넣어
  (a) 라이브가 다시 커지고 (b) 아카이브 부품과 같은 키가 라이브·부품 양쪽에 생겨
  통합 조회의 중복 제거(뒤 부품 우선)에 의존하게 됐다.

규칙
  · 봉 ts_utc >= 보관 창 시작(retention_cutoff_utc)  → 라이브(기존 경로 그대로)
  · 봉 ts_utc <  보관 창 시작                         → **최신 아카이브 부품**에 INSERT OR IGNORE
  · 영수증(bar_receipts)도 봉과 같은 목적지에 넣는다(수신 시각은 '지금').
  · 둘 다 INSERT OR IGNORE — 기존 값·기존 최초 수신 시각을 덮어쓰지 않는다.
  · 부품 쓰기가 실패하면 **라이브로 폴백**한다(데이터 손실 0). 폴백은 결과에 남긴다.

경계
  · 이 모듈은 어떤 봉도 지우지 않는다.
  · 보관 창 기준은 `state/archive/us_history_manifest.json` 의 `retention_cutoff_utc`(절체 시 기록)이며,
    없으면 `cutovers[-1].cutoff_et`(ET 자정)에서 계산한다. 둘 다 없으면 라우팅하지 않는다(라이브 유지).

사용
  python3 research/us_bar_routing.py --state-dir "<US state>" --status
  python3 research/us_bar_routing.py --state-dir "<US state>" --selftest
  (수집기) from us_bar_routing import route_rows
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
ET = timezone(timedelta(hours=-5))          # 미 동부 표준시(11월)
DEFAULT_STATE = Path("<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state")

_ARCH_CONN = {"path": None, "conn": None}


def manifest_path(state_dir) -> Path:
    return Path(state_dir) / "archive" / "us_history_manifest.json"


def _load_manifest(state_dir):
    try:
        return json.loads(manifest_path(state_dir).read_text(encoding="utf-8"))
    except Exception:
        return None


def history_files(state_dir):
    man = _load_manifest(state_dir) or {}
    out = []
    for p in man.get("history_files") or []:
        q = Path(p) if os.path.isabs(str(p)) else Path("<WORKSPACE>") / str(p)
        if q.exists():
            out.append(q)
    return out


def retention_cutoff(state_dir):
    """보관 창 시작(UTC epoch). 없으면 None — 그때는 라우팅하지 않는다."""
    man = _load_manifest(state_dir) or {}
    if isinstance(man.get("retention_cutoff_utc"), int):
        return {"cut_utc": int(man["retention_cutoff_utc"]),
                "cut_et": man.get("retention_cutoff_et"),
                "source": "manifest.retention_cutoff_utc"}
    cut = man.get("cutovers") or []
    for c in reversed(cut):
        ce = c.get("cutoff_et")
        if ce:
            try:
                t = int(datetime.strptime(ce, "%Y-%m-%d").replace(tzinfo=ET).timestamp())
                return {"cut_utc": t, "cut_et": ce, "source": "manifest.cutovers[-1].cutoff_et"}
            except Exception:
                continue
    return None


def newest_part(state_dir):
    files = history_files(state_dir)
    return files[-1] if files else None


def route_target(state_dir, ts_utc):
    """봉 하나의 목적지 — 'live' 또는 부품 경로(문자열)."""
    rc = retention_cutoff(state_dir)
    if not rc:
        return "live"
    if int(ts_utc) >= rc["cut_utc"]:
        return "live"
    part = newest_part(state_dir)
    return str(part) if part else "live"


def _arch_conn(part_path):
    if _ARCH_CONN["path"] == part_path and _ARCH_CONN["conn"] is not None:
        return _ARCH_CONN["conn"]
    c = sqlite3.connect(part_path, timeout=30)
    c.execute("PRAGMA busy_timeout=30000")
    _ARCH_CONN["path"], _ARCH_CONN["conn"] = part_path, c
    return c


def close_arch():
    if _ARCH_CONN["conn"] is not None:
        try:
            _ARCH_CONN["conn"].close()
        except Exception:
            pass
    _ARCH_CONN["path"], _ARCH_CONN["conn"] = None, None


def split_rows(state_dir, rows):
    rc = retention_cutoff(state_dir)
    if not rc:
        return list(rows), [], None
    cut = rc["cut_utc"]
    live = [r for r in rows if int(r[1]) >= cut]
    old = [r for r in rows if int(r[1]) < cut]
    return live, old, rc


def route_rows(rows, state_dir, record_receipt=True, now_ts=None):
    """목적지별 INSERT OR IGNORE. 반환: {'live': n, 'archive': n, 'archive_path', 'fallback', 'cut'}

    rows: (symbol, ts_utc, ts_kst, open, high, low, close, volume) — 라이브 커넥션으로 넣을 행만 돌려준다.
    """
    if not rows:
        return {"live": 0, "archive": 0, "archive_path": None, "fallback": False, "cut": None}
    live, old, rc = split_rows(state_dir, rows)
    out = {"live": len(live), "archive": 0, "archive_path": None, "fallback": False,
           "cut": (rc or {}).get("cut_utc")}
    if not old:
        return out
    part = newest_part(state_dir)
    if not part:
        out["fallback"] = True
        out["live"] = len(rows)
        return out
    now_ts = int(now_ts or time.time())
    try:
        c = _arch_conn(str(part))
        before = c.total_changes
        c.executemany("INSERT OR IGNORE INTO candles_1m "
                      "(symbol, ts_utc, ts_kst, open, high, low, close, volume) VALUES (?,?,?,?,?,?,?,?)", old)
        n = c.total_changes - before
        if record_receipt:
            c.executemany("INSERT OR IGNORE INTO bar_receipts (symbol, bar_ts, received_at) VALUES (?,?,?)",
                          [(r[0], int(r[1]), now_ts) for r in old])
        c.commit()
        out["archive"] = n
        out["archive_path"] = str(part)
    except Exception as exc:
        # 부품에 못 쓰면 라이브로 폴백(손실 0) — 실패는 숨기지 않는다.
        out["fallback"] = True
        out["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:160])
        out["live"] = len(rows)
        out["archive"] = 0
        try:
            close_arch()
        except Exception:
            pass
        return out
    return out


def status(state_dir):
    man = _load_manifest(state_dir) or {}
    parts = history_files(state_dir)
    rc = retention_cutoff(state_dir)
    d = {"state_dir": str(state_dir), "manifest": str(manifest_path(state_dir)),
         "manifest_exists": bool(man), "retention": rc,
         "parts": [{"name": p.name, "bytes": p.stat().st_size, "mtime": int(p.stat().st_mtime)} for p in parts],
         "union_rows_total": man.get("union_rows_total"),
         "live_rows_manifest": man.get("live_rows"),
         "history_rows_total": man.get("history_rows_total")}
    return d


def _selftest(state_dir):
    """사본 state 에서 라우팅 규칙·멱등·충돌 안전을 점검한다(원본 무변경: ts 미래/과거 더미)."""
    rc = retention_cutoff(state_dir)
    assert rc, "retention cutoff 없음"
    res = {"retention": rc, "part": str(newest_part(state_dir))}
    cut = rc["cut_utc"]
    part = newest_part(state_dir)
    c = sqlite3.connect(str(part), timeout=30)
    base_rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    d = {"live": 0, "archive": 0, "archive_path": None, "fallback": False, "cut": None}
    c.close()
    close_arch()
    _ARCH_CONN["path"], _ARCH_CONN["conn"] = str(part), sqlite3.connect(str(part), timeout=30)
    conn = _ARCH_CONN["conn"]
    # ① 과거 키(이미 있을 수 있음) → 멱등(신규 0)
    old_key = conn.execute("select symbol, ts_utc from candles_1m order by ts_utc desc limit 1").fetchone()
    rows_old = [(old_key[0], old_key[1], datetime.fromtimestamp(old_key[1], KST).strftime("%Y-%m-%dT%H:%M:%S"),
                 9.9, 9.9, 9.9, 9.9, 9.9)]
    r1 = route_rows(rows_old, state_dir)
    after1 = conn.execute("select count(*) from candles_1m").fetchone()[0]
    val = conn.execute("select open from candles_1m where symbol=? and ts_utc=?", (old_key[0], old_key[1])).fetchone()[0]
    res["idempotent"] = {"damage_free": after1 == base_rows, "value_kept": val != 9.9}
    # ② 새 과거 키(창 밖, 없는 키) → 부품으로 1행
    ts_new = cut - 86400 * 3 + 37
    rows_new = [("ZZTEST", ts_new, datetime.fromtimestamp(ts_new, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                 1.0, 1.0, 1.0, 1.0, 1.0)]
    before = conn.execute("select count(*) from candles_1m").fetchone()[0]
    r2 = route_rows(rows_new, state_dir)
    after2 = conn.execute("select count(*) from candles_1m").fetchone()[0]
    res["archive_route"] = {"added": after2 - before, "report": r2}
    # ③ 창 안 키 → live (conn 대상) — 여기서는 라우팅 결과가 live 로 분류되는지만 본다
    live, old, _ = split_rows(state_dir, rows_new + [("ZZLIVE", cut + 60,
                             datetime.fromtimestamp(cut + 60, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                             1.0, 1.0, 1.0, 1.0, 1.0)])
    res["split"] = {"live": len(live), "old": len(old)}
    # 정리(시험 행 삭제)
    conn.execute("delete from candles_1m where symbol in ('ZZTEST','ZZLIVE')")
    conn.execute("delete from bar_receipts where symbol in ('ZZTEST','ZZLIVE')")
    conn.commit()
    final = conn.execute("select count(*) from candles_1m").fetchone()[0]
    res["cleanup_restores"] = final == base_rows
    close_arch()
    res["PASS"] = bool(res["idempotent"]["damage_free"] and res["idempotent"]["value_kept"]
                       and res["archive_route"]["added"] == 1 and res["split"]["live"] == 1
                       and res["cleanup_restores"])
    return res


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", default=str(DEFAULT_STATE))
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(argv)
    if a.selftest:
        r = _selftest(a.state_dir)
        print(json.dumps(r, ensure_ascii=False, indent=1))
        return 0 if r["PASS"] else 1
    print(json.dumps(status(a.state_dir), ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
