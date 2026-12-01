#!/usr/bin/env python3
"""US 1분봉 통합 조회 (2026-11-24 84차 트랙A — US DB 절체 후).

배경: `us_1m.db`가 512MiB 파일 상한(ulimit -f)에 닿아 2026-11-24 14:50 KST 에
최근 3개 ET 세션 + 종목별 최신 봉만 라이브에 남기고 과거를
`state/archive/us_1m_hist_*.db` 로 옮겼다(겹침 0). 기존 연구 코드는 `us_1m.db`만 열기
때문에, 긴 이력이 필요한 분석은 이 모듈로 **한 연결에서 라이브+이력을 합쳐** 읽는다.

사용
    from us_history import connect_us
    con = connect_us()          # 라이브 + 이력 ATTACH + candles_1m_all / bar_receipts_all 뷰
    con.execute("select count(*) from candles_1m_all").fetchone()
    con.close()

    con = connect_us(with_history=False)   # 라이브만(종전과 동일)

경계
  · 라이브·이력 모두 `mode=ro` + `query_only=ON` 으로만 연다(쓰기 금지).
  · 이력 파일 목록은 `state/archive/us_history_manifest.json` 이 유일한 기준이다.
    (전량 백업 `us_1m_full_*.db`·절체 전 사본 `us_1m_precutover_*.db` 는 라이브와 겹치므로 넣지 않는다.)
  · 라이브에 있는 봉은 라이브 값이 이긴다(뷰에서 NOT EXISTS 로 중복 제거).
  · 이력 부품끼리도 같은 키가 겹칠 수 있다 — 라이브가 과거 봉을 백필로 다시 받아 넣었다가
    다음 절체에서 그 봉이 새 부품으로 넘어가면, 그 키는 **이전 부품에도 이미 있다**(2026-11-25 절체에서
    12건 실측: 11-18 ET 애프터장 봉, 이전 부품 volume≠0 / 라이브 사본 volume=0).
    그래서 부품끼리의 중복도 여기서 접는다 — **매니페스트 순서상 뒤(=최근 추가) 부품이 이긴다**.
    (절체 직전 라이브가 이기던 값을 그대로 유지해, 절체 전후 통합 조회 결과가 같아진다.)
    접지 않으면 같은 봉이 2행으로 세어져 행수·지문이 부풀려진다.
"""
from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path

os.environ.setdefault("SQLITE_TMPDIR", "<WORKSPACE>/.sqltmp")
Path("<WORKSPACE>/.sqltmp").mkdir(parents=True, exist_ok=True)

ROOT = Path("<WORKSPACE>")
STATE = ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state"
LIVE = STATE / "us_1m.db"
MANIFEST = STATE / "archive" / "us_history_manifest.json"


def history_files():
    try:
        m = json.loads(MANIFEST.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    out = []
    for p in m.get("history_files", []):
        q = Path(p) if os.path.isabs(p) else ROOT / p
        if q.exists():
            out.append(q)
    return out


def connect_us(with_history=True, live=LIVE):
    con = sqlite3.connect(f"file:{live}?mode=ro", uri=True, timeout=60)
    con.execute("PRAGMA busy_timeout=30000")
    files = history_files() if with_history else []
    if files:
        n = len(files)
        for i, f in enumerate(files):
            con.execute(f"ATTACH DATABASE ? AS hist{i}", (f"file:{f}?mode=ro",))
        # 부품 i 는 자기보다 뒤(최근) 부품에 같은 키가 있으면 비켜준다 → 겹침은 최신 부품 값이 이긴다.
        def newer_excl(i, sym_col, ts_col):
            return "".join(
                f" AND NOT EXISTS (SELECT 1 FROM hist{j}.candles_1m d"
                f" WHERE d.symbol = {sym_col} AND d.ts_utc = {ts_col})"
                for j in range(i + 1, n))

        def newer_excl_r(i, sym_col, ts_col):
            return "".join(
                f" AND NOT EXISTS (SELECT 1 FROM hist{j}.bar_receipts d"
                f" WHERE d.symbol = {sym_col} AND d.bar_ts = {ts_col})"
                for j in range(i + 1, n))

        parts = [
            "SELECT h.symbol, h.ts_utc, h.open, h.high, h.low, h.close, h.volume"
            f" FROM hist{i}.candles_1m h WHERE 1{newer_excl(i, 'h.symbol', 'h.ts_utc')}"
            for i in range(n)]
        union = " UNION ALL ".join(parts)
        con.execute(f"""
            CREATE TEMP VIEW candles_1m_all AS
              SELECT symbol, ts_utc, open, high, low, close, volume FROM main.candles_1m
              UNION ALL
              SELECT h.symbol, h.ts_utc, h.open, h.high, h.low, h.close, h.volume
                FROM ({union}) h
               WHERE NOT EXISTS (SELECT 1 FROM main.candles_1m m
                                  WHERE m.symbol = h.symbol AND m.ts_utc = h.ts_utc)
        """)
        rparts = [
            "SELECT h.symbol, h.bar_ts, h.received_at"
            f" FROM hist{i}.bar_receipts h WHERE 1{newer_excl_r(i, 'h.symbol', 'h.bar_ts')}"
            for i in range(n)]
        runion = " UNION ALL ".join(rparts)
        con.execute(f"""
            CREATE TEMP VIEW bar_receipts_all AS
              SELECT symbol, bar_ts, received_at FROM main.bar_receipts
              UNION ALL
              SELECT r.symbol, r.bar_ts, r.received_at
                FROM ({runion}) r
               WHERE NOT EXISTS (SELECT 1 FROM main.bar_receipts m
                                  WHERE m.symbol = r.symbol AND m.bar_ts = r.bar_ts)
        """)
    else:
        con.execute("CREATE TEMP VIEW candles_1m_all AS SELECT * FROM main.candles_1m")
    con.execute("PRAGMA query_only=ON")   # 뷰 생성 후 잠근다(먼저 걸면 TEMP 뷰 생성이 거부된다)
    return con


def describe(con):
    d = {}
    for v in ("candles_1m_all", "bar_receipts_all"):
        try:
            d[v] = con.execute(f"select count(*) from {v}").fetchone()[0]
        except sqlite3.OperationalError:
            d[v] = None
    d["live_rows"] = con.execute("select count(*) from candles_1m").fetchone()[0]
    d["history_files"] = [str(p) for p in history_files()]
    return d


if __name__ == "__main__":
    c = connect_us()
    print(json.dumps(describe(c), ensure_ascii=False, indent=1))
