#!/usr/bin/env python3
"""85차 트랙B — US 수집기 부분봉 정규화 배포 패치 (달력 패치 **뒤에** 적용).

· 원본 백업: research/.p85_track_b/check_sh_pre_p85partial.sh (달력 패치 직후 상태)
· 요점
  1) 저장 직전 `normalize_bars()`: 초≠0 부분봉을 분 키로 내리고, 같은 분은 확정봉(초=0) 우선.
  2) `store_bars()`: 이번 회차에서 처음 들어간 임시봉만 `partial_minutes` 에 표시하고,
     나중에 확정봉이 오면 **그 임시봉만** 교체한다. 이미 확정된 봉은 절대 덮어쓰지 않는다
     (후일 정정값의 과거 판단 소급 유입 방지). 기존 원천 행은 건드리지 않는다.
  3) 원천 시각·최초 수신시각은 `record_receipts(raw_rows)` 로 그대로 보존하고,
     정규화로 값이 바뀐 건은 `state/partial_bar_norm.jsonl` 에 남긴다.
  4) 하트비트/드라이런 출력에 정규화 건수를 더한다(관측 가능하게).
"""
from __future__ import annotations

import hashlib
import os
import shutil
import sys
from pathlib import Path

ROOT = Path("<WORKSPACE>")
CHECK = ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "check.sh"
BACKUP = ROOT / "research" / ".p85_track_b" / "check_sh_pre_p85partial.sh"

OLD_INIT = """    processed = 0
"""
NEW_INIT = """    processed = 0
    bars_new = 0            # 85차: 실제 새 행(정규화 후)
    bars_confirmed = 0      # 85차: 임시봉을 확정봉으로 교체한 건수
"""

OLD_INSERT = '''            cur_price = rows[-1][6] if rows else meta.get("regularMarketPrice")
            if rows:
                conn.executemany(
                    "INSERT OR IGNORE INTO candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    rows,
                )
                record_receipts(conn, rows, 0, 1)
                delta_bars += len(rows)
'''

NEW_INSERT = '''            # 85차 트랙B: 부분봉(초≠0)을 분 키로 정규화한다 — 같은 분은 확정봉이 이긴다.
            #   원천 행은 덮어쓰지 않고, 원천 시각·최초 수신시각은 record_receipts(raw_rows) 로
            #   bar_receipts 에 그대로 남긴다. 정규화로 값이 바뀐 건만 partial_bar_norm.jsonl 에 적는다.
            raw_rows = rows
            rows, norm_partial, norm_aligned = normalize_bars(raw_rows)
            cur_price = rows[-1][6] if rows else meta.get("regularMarketPrice")
            if rows:
                _n_new, _n_conf = store_bars(conn, sym, norm_partial, norm_aligned, PARTIAL_LOG)
                record_receipts(conn, raw_rows, 0, 1)
                delta_bars += len(raw_rows)
                bars_new += _n_new
                bars_confirmed += _n_conf
'''

OLD_INITDB = '''    conn.execute("CREATE INDEX IF NOT EXISTS ix_bar_receipts_at ON bar_receipts(received_at)")
    conn.commit()
'''
NEW_INITDB = '''    conn.execute("CREATE INDEX IF NOT EXISTS ix_bar_receipts_at ON bar_receipts(received_at)")
    # 85차 트랙B: 같은 분에 먼저 들어온 임시봉 표시(확정봉이 오면 이것만 교체한다).
    conn.execute("""
        CREATE TABLE IF NOT EXISTS partial_minutes (
            symbol TEXT NOT NULL,
            minute_ts INTEGER NOT NULL,
            raw_ts INTEGER NOT NULL,
            seen_at INTEGER NOT NULL,
            PRIMARY KEY(symbol, minute_ts)
        )
    """)
    conn.commit()
'''

FUNCS = '''

PARTIAL_LOG = []   # 이번 회차 정규화 기록(운영: state/partial_bar_norm.jsonl 로 1회 append)
_INS_BAR = ("INSERT OR IGNORE INTO candles_1m "
            "(symbol, ts_utc, ts_kst, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")


def normalize_bars(raw_rows):
    """85차 트랙B — 부분봉 정규화. (정렬된 분 단위 행, 임시봉 목록, 확정봉 목록) 반환.

    · 초≠0 행은 분 시작으로 내린다(원천 시각은 임시봉 목록·bar_receipts 에 남는다).
    · 같은 분에 확정봉이 있으면 확정봉이 이긴다(배치 안 순서와 무관).
    · 반환 행은 ts 오름차순으로 정렬한다 — 역순 수신·중복 분에 스캐너 창이 흔들리지 않게.
    """
    by_min = {}
    for r in raw_rows:
        sym, ts, ts_kst, o, h, l, c, v = r
        if ts % 60:
            m = ts - ts % 60
            if m not in by_min:   # 같은 분 임시봉이 여러 번이면 첫 행(결정적)
                by_min[m] = (sym, m, datetime.fromtimestamp(m, tz=KST).strftime("%Y-%m-%dT%H:%M:%S"),
                             float(o), float(h), float(l), float(c), float(v), 0, ts)
        else:
            by_min[ts] = (sym, ts, ts_kst, float(o), float(h), float(l), float(c), float(v), 1, ts)
    ordered = [by_min[k] for k in sorted(by_min)]
    rows = [t[:8] for t in ordered]
    partial = [(t[0], t[1], t[9], t[2], t[3], t[4], t[5], t[6], t[7]) for t in ordered if not t[8]]
    aligned = [t[:8] for t in ordered if t[8]]
    return rows, partial, aligned


def store_bars(conn, sym, partial, aligned, evidence):
    """85차 트랙B — 같은 분은 확정봉 우선, 확정된 봉은 다시 쓰지 않는다.

    partial: (symbol, minute, raw_ts, ts_kst, o, h, l, c, v)
    aligned: (symbol, ts, ts_kst, o, h, l, c, v)

    반환 (신규 행 수, 임시봉→확정봉 교체 수).
    ① 임시봉은 행 단위로 넣고, 실제로 들어간 것만 partial_minutes 에 표시한다(증거 1건).
    ② 확정봉은 executemany 로 넣고, partial_minutes 에 표시된 분(임시봉)만 교체한다.
       이미 확정된 봉은 INSERT OR IGNORE 가 그대로 두므로 후일 값이 소급 유입되지 않는다.
    """
    now_ts = int(time.time())
    new_rows = 0
    confirmed = 0
    for s, m, raw_ts, ts_kst, o, h, l, c, v in partial:
        cur = conn.execute(_INS_BAR, (s, m, ts_kst, o, h, l, c, v))
        if cur.rowcount:
            new_rows += 1
            conn.execute(
                "INSERT OR REPLACE INTO partial_minutes (symbol, minute_ts, raw_ts, seen_at) VALUES (?, ?, ?, ?)",
                (s, m, int(raw_ts), now_ts))
            if len(evidence) < 3000:
                evidence.append({"s": s, "minute": m, "raw": int(raw_ts), "kept": "partial"})
    if not aligned:
        return new_rows, confirmed
    prov = dict(conn.execute("SELECT minute_ts, raw_ts FROM partial_minutes WHERE symbol=?", (sym,)).fetchall())
    before = conn.total_changes
    conn.executemany(_INS_BAR, aligned)
    new_rows += conn.total_changes - before
    if prov:
        for s, ts, ts_kst, o, h, l, c, v in aligned:
            if ts in prov:
                conn.execute(
                    "UPDATE candles_1m SET open=?, high=?, low=?, close=?, volume=?, ts_kst=? "
                    "WHERE symbol=? AND ts_utc=?", (o, h, l, c, v, ts_kst, s, ts))
                conn.execute("DELETE FROM partial_minutes WHERE symbol=? AND minute_ts=?", (s, ts))
                confirmed += 1
                if len(evidence) < 3000:
                    evidence.append({"s": s, "minute": ts, "raw": prov[ts], "kept": "aligned"})
    return new_rows, confirmed
'''


def main() -> int:
    src = CHECK.read_text(encoding="utf-8")
    if "normalize_bars" in src:
        print("already patched")
        return 0
    BACKUP.parent.mkdir(parents=True, exist_ok=True)
    if not BACKUP.exists():
        shutil.copy2(CHECK, BACKUP)
    for anchor in (OLD_INIT, OLD_INSERT, OLD_INITDB):
        assert anchor in src, "anchor not found: %r" % anchor[:60]
    out = src.replace(OLD_INIT, NEW_INIT, 1)
    out = out.replace(OLD_INSERT, NEW_INSERT, 1)
    out = out.replace(OLD_INITDB, NEW_INITDB, 1)
    # 헬퍼는 모듈 수준(게이트 함수 뒤)에 둔다.
    gate_end = out.index("\n\ntry:\n    if PENDING_PATH.exists():")
    out = out[:gate_end] + "\n" + FUNCS.strip("\n") + out[gate_end:]
    # 정규화 기록을 회차 끝에서 한 번 append(작게 유지: 3,000줄).
    OLD_TAIL = '''    slot_key = "%s-%02d-%d" % (today_str, now.hour, now.minute // 30)'''
    NEW_TAIL = '''    # 85차 트랙B: 이번 회차 정규화 기록(있을 때만) — 원천 시각 보존 증거.
    if PARTIAL_LOG:
        try:
            with open(STATE_DIR / "partial_bar_norm.jsonl", "a", encoding="utf-8") as _pf:
                for _e in PARTIAL_LOG:
                    _pf.write(json.dumps(dict(_e, at=now.isoformat()), ensure_ascii=False) + "\\n")
        except Exception:
            pass

    slot_key = "%s-%02d-%d" % (today_str, now.hour, now.minute // 30)'''
    assert OLD_TAIL in out, "tail anchor not found"
    out = out.replace(OLD_TAIL, NEW_TAIL, 1)
    OLD_DRY = '''            "delta_bars": delta_bars,'''
    NEW_DRY = '''            "delta_bars": delta_bars,
            "bars_new": bars_new,
            "bars_confirmed_from_partial": bars_confirmed,
            "partial_norm_events": len(PARTIAL_LOG),'''
    assert OLD_DRY in out, "dry anchor not found"
    out = out.replace(OLD_DRY, NEW_DRY, 1)

    tmp = CHECK.with_suffix(".sh.p85tmp")
    tmp.write_text(out, encoding="utf-8")
    os.replace(tmp, CHECK)
    print("patched", CHECK)
    print("sha256_after", hashlib.sha256(CHECK.read_bytes()).hexdigest())
    return 0


if __name__ == "__main__":
    sys.exit(main())
