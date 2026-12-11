#!/usr/bin/env python3
"""KR 1분봉 통합 조회 shim (2026-11-25 85차 트랙A — 다중 이력 파트).

배경
  · `kr_1m.db`는 파일 1개 상한(512MiB)에 닿지 않게 최근 3세션+종목별 최신 봉만 남기고
    나머지를 `state/archive/`로 옮긴다(2026-11-24 82차, 2026-11-25 85차).
  · 85차부터 이력은 **여러 파트**다: `kr_1m_hist_<구간>.db`(절체 때 잘라낸 구간, 라이브 값 우선)
    + `kr_1m_full_<구간>.db`(그 이전 전량 아카이브). 종전 코드는 마지막 `kr_1m_full_*` 1개만
    붙였기 때문에, 새로 만든 hist 파트를 못 읽었다.

사용
    from kr_history import connect_kr
    con = connect_kr()                     # 라이브 + 모든 이력 파트 + candles_1m_all 뷰
    con.execute("select count(*) from candles_1m_all").fetchone()
    con.close()

    con = connect_kr(with_archive=False)   # 라이브만(수집기와 동일 시야)

경계
  · 모든 파일을 `mode=ro` + `query_only=ON`으로만 연다(쓰기 금지).
  · `candles_1m_all`은 라이브 우선, 그다음 최신 파트 우선으로 중복 키를 제거한 UNION 뷰다.
  · 수집기(check.sh)에는 이 shim을 걸지 말 것 — 쓰기 경로다.
"""
from __future__ import annotations

import os
import sqlite3
from pathlib import Path

import safe_ro  # research/ 안전 읽기 도우미 — WAL 1분봉 DB 를 읽기전용 샌드박스에서도 읽는다

os.environ.setdefault("SQLITE_TMPDIR", "<WORKSPACE>/.sqltmp")
Path("<WORKSPACE>/.sqltmp").mkdir(parents=True, exist_ok=True)

ROOT = Path("/workspace")
STATE = ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
LIVE = STATE / "kr_1m.db"
ARCHIVE_DIR = STATE / "archive"
MANIFEST = ARCHIVE_DIR / "kr_history_manifest.json"

COLS = "symbol, ts_utc, ts_kst, open, high, low, close, volume"


def archive_files():
    """우선순위 순서의 이력 파트 목록.

    1순위: `archive/kr_history_manifest.json` 의 `parts`(절체가 명시적으로 기록한 활성 파트).
    2순위(매니페스트 없음): 가장 최근 `kr_1m_full_*.db` 1개.

    ※ 이름 규칙으로 glob 하지 않는다 — 잘린 사본·폐기 파트가 섞이면 ATTACH 상한(10)을 넘고,
      오래된 파트가 우선순위에 끼어 중복 제거 순서가 틀어진다.
    """
    try:
        import json
        man = json.loads(MANIFEST.read_text(encoding="utf-8"))
        parts = [ARCHIVE_DIR / Path(p).name for p in man.get("parts", [])]
        parts = [p for p in parts if p.exists()]
        if parts:
            return parts
    except (OSError, ValueError):
        pass
    full = sorted(ARCHIVE_DIR.glob("kr_1m_full_*.db"))
    return full[-1:]


def _live_min(con):
    row = con.execute("select min(ts_utc) from main.candles_1m").fetchone()
    return row[0] if row and row[0] is not None else None


def _view_sql(aliases, live_min):
    """라이브 우선, 앞선 파트 우선. 같은 키는 먼저 나온 소스 값이 이긴다."""
    parts = [f"SELECT {COLS} FROM main.candles_1m"]
    prev = ["main"]
    for alias in aliases:
        conds = [f"NOT EXISTS (SELECT 1 FROM {p}.candles_1m d "
                 f"WHERE d.symbol=c.symbol AND d.ts_utc=c.ts_utc)" for p in prev]
        where = (" WHERE " + " AND ".join(conds)) if conds else ""
        parts.append(f"SELECT {COLS} FROM {alias}.candles_1m c{where}")
        prev.append(alias)
    return "CREATE TEMP VIEW candles_1m_all AS " + "\nUNION ALL\n".join(parts)


def connect_kr(with_archive=True, live=None, parts=None):
    live = Path(live or os.environ.get("KR_LIVE_DB") or LIVE)
    # 2026-12-03 DOT01: WAL 전환 뒤 읽기전용 샌드박스에서는 `-shm` 을 못 만들어 `mode=ro` 첫 조회가
    #   실패한다. `-wal` 이 깨끗(없음/0바이트)할 때만 immutable 로 폴백하고, `-wal` 이 남아 있으면
    #   구값을 읽지 않도록 그대로 실패한다.
    con = safe_ro.open_ro_simple(live, timeout=60)
    con.execute("PRAGMA busy_timeout=60000")
    if with_archive:
        if parts is None:
            env = os.environ.get("KR_HIST_PARTS")
            parts = [Path(p) for p in env.split(":")] if env else archive_files()
        aliases = []
        for i, p in enumerate(parts):
            if not Path(p).exists():
                continue
            alias = f"h{i}"
            con.execute(f"ATTACH DATABASE ? AS {alias}", (f"file:{p}?mode=ro",))
            aliases.append(alias)
        if aliases:
            # 2026-12-08: safe_ro._probe 가 남기는 `PRAGMA query_only=1` 때문에 TEMP VIEW 생성이
            #   `attempt to write a readonly database` 로 실패했다(이력 파트가 있을 때만 재현).
            #   TEMP VIEW 는 임시 DB 만 건드리므로 생성 동안만 플래그를 내리고 곧바로 되돌린다.
            con.execute("PRAGMA query_only=OFF")
            try:
                con.execute(_view_sql(aliases, _live_min(con)))
            finally:
                con.execute("PRAGMA query_only=ON")
            for alias in aliases:
                try:
                    con.execute(f"PRAGMA {alias}.query_only=ON")
                except sqlite3.Error:
                    pass
    con.execute("PRAGMA query_only=ON")
    return con


def describe(con):
    out = {"live": str(LIVE)}
    for row in con.execute("PRAGMA database_list").fetchall()[1:]:
        out[row[1]] = row[2]
    return out


if __name__ == "__main__":
    c = connect_kr()
    print(describe(c))
    print("live rows  ", c.execute("select count(*) from main.candles_1m").fetchone()[0])
    try:
        print("union rows ", c.execute("select count(*) from candles_1m_all").fetchone()[0])
        print("union range", c.execute("select min(ts_utc), max(ts_utc) from candles_1m_all").fetchone())
    except sqlite3.Error as exc:
        print("archive attach failed:", exc)
    c.close()
