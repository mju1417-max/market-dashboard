#!/bin/sh
set -e
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
export CHECK_DIR
CHECK_T0=$(date +%s 2>/dev/null)
set +e
python3 - <<'PY'
import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from pathlib import Path

START_MONO = time.monotonic()
KST = timezone(timedelta(hours=9))
STATE_DIR = Path("state")
HIST_PATH = STATE_DIR / "market_history.json"
PATTERNS_PATH = STATE_DIR / "surge_patterns.json"
PENDING_PATH = STATE_DIR / "pending_report.json"
CURSOR_PATH = STATE_DIR / "collector_cursor.json"
DB_PATH = STATE_DIR / "kr_1m.db"
# 94차(2026-11-27): Yahoo 404 격리 목록 — 상장폐지·티커변경 종목을 매 회차 재시도하지 않는다.
QUARANTINE_PATH = STATE_DIR / "yahoo_404_quarantine.json"

# A248(2026-12-08) P3·P4 — 예산을 '회전 전용'으로 정렬했다.
#   종전에는 유니버스 스크레이프(6.3초)+네이버 보강(7.1초)이 같은 34초 예산을 먼저 깎아 회전이 26.1초만
#   쓰고 시작했고, `action.md`·복구 판정(`kr_scan_recovery_latest.json`)에 적힌 42.0초와도 달랐다.
#   이제 회전 예산은 **네이버 보강이 끝난 시각**부터 세고, 전체 셸 상한(60초)은 HARD_STOP_SEC 이 막는다.
TIME_BUDGET_SEC = 42.0          # Yahoo 1분봉 순환 수집 예산(회전 시작 기준) — action.md·복구 판정의 42.0초와 정렬
HARD_STOP_SEC = 54.0            # 방어선: 회차 시작 기준 이 시각 뒤에는 새 종목을 시작하지 않는다(셸 60초 − 여유 6초)
CURSOR_FLUSH_SEC = 3.0          # 회차가 상한(60초)에 잘려도 처리 위치를 잃지 않게 부분 저장하는 주기
NAVER_TURNOVER_N = 110           # 네이버 실시간 분봉 보강: 거래대금 상위(나머지 자리를 채운다)
NAVER_MOVER_N = 35               # 네이버 실시간 분봉 보강: 상승률 상위(자리를 미리 떼어 둔다)
NAVER_SURGE_N = 15               # 네이버 실시간 분봉 보강: 방금/오늘 급등 각각
NAVER_MAX = 170                  # 네이버 보강 총 상한(기존 47 → 170)
NAVER_BUDGET_SEC = 8.0           # 보강 단계 자체의 시간 상한(초)
# A248 P3: `as_completed(timeout=)` 은 '다음 결과' 하나를 기다리는 시간이라, 결과가 8초보다 촘촘히
#   늦게 들어오면 회차 전체가 길어진다(12-08 19:14 장외 실측: 155종목·62,613행에 36초 → 회전 0종목).
#   회전 예산은 네이버 뒤에서 세므로, 보강 단계에 **회차 벽시계 상한**을 따로 걸어 셸 60초를 지킨다.
NAVER_WALL_CAP_SEC = 18.0        # 회차 시작 기준 — 유니버스(6.3초) + 보강(정상 7.1초) + 여유 4.6초
NAVER_WORKERS = 20               # 실측: 160종목 16워커 8.8초 / 24워커 6.0초(에러 0)
NAVER_TIMEOUT_SEC = 4            # 보강 요청 1건 타임아웃(막힘 1건이 회차를 못 잡아먹게)
PRIORITY_MAX = 24                # 급등 우선 수집 상한(순환 수집이 굶지 않게)
HOT_LIST_PATH = STATE_DIR / "hot_symbols.json"
SCAN_LEDGER_PATH = STATE_DIR / "scan_ledger.json"        # 종목별 마지막 방문 시각(LRU 순환·미처리 판정)
COVERAGE_ROUND_PATH = STATE_DIR / "scan_coverage_round.json"  # 회차 커버리지(대상·완료·제외·미처리)

# 요청 헤더 — 기존 UA 그대로(2026-11-18 실측: 이 UA로 야후 차트 12/12 정상,
# 네이버 분봉·fchart·marketValue 도 모두 정상). 429 는 수집 루프의 백오프가 막는다.
UA = "Mozilla/5.0 (compatible; KRStockAnalyzer/1.0)"
YAHOO_GAP_FULL_SEC = 6 * 3600    # 이보다 밀린 종목은 range=5d 전량 재수집(장기 구멍 방지)
YAHOO_FALLBACK_RANGE = "5d"


def load_json(path, default):
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return default


def save_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def fetch_json(url, timeout=10):
    req = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": UA,
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read(2_097_152).decode("utf-8"))


def parse_num(val):
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).replace(",", "").replace("%", "").strip()
    try:
        return float(s)
    except ValueError:
        return 0.0


def run_kr_s16_daily(elapsed=0.0):
    """KR_S16 일봉 스윙 전진검증을 갱신하고 요약을 돌려준다 (하루 1회 고정이 아니라 매 회차 재개).

    2026-11-20 P0-1: 평가일 T 를 자기 DB 최대일에서 유도해 11-18 에 자기잠금됐다. 이제 스크립트가
    거래소 영업일 캘린더로 목표일을 정하고, 빠진 날짜(11-19·11-20)를 종목 단위로 소급 적재하되
    예산이 모자라면 다음 회차가 DB 상태에서 남은 종목을 다시 계산해 이어받는다. 그래서 이 함수를
    장 마감 후 매 check 회차(15:46~)에서 부른다 — 끝난 뒤 실행은 0.3초 no-op 이다.
    남은 시간에서 예산을 깎아 60초 셸 상한을 넘기지 않는다.
    """
    check_dir = Path(os.environ.get("CHECK_DIR") or str(Path.cwd()))
    ws = check_dir.resolve().parent.parent
    script = ws / "research" / "forward_tracker_kr_s16.py"
    out_state = check_dir / "state" / "forward_trades_kr_s16.json"
    if not script.exists():
        return {"ok": False, "error": "script_missing"}
    remain = max(8.0, 56.0 - float(elapsed or 0))
    budget = max(4.0, min(32.0, remain - 4.0))
    t0 = time.monotonic()
    try:
        import subprocess
        with open(check_dir / "state" / "kr_s16_daily.log", "w", encoding="utf-8") as fh:
            proc = subprocess.run(
                [sys.executable, str(script), "--mode", "daily",
                 "--state-dir", str(check_dir / "state"),
                 "--budget", "%.1f" % budget, "--quiet"],
                cwd=str(ws), stdout=fh, stderr=subprocess.STDOUT, timeout=remain,
            )
        rc = proc.returncode
    except Exception as exc:
        return {"ok": False, "error": type(exc).__name__, "seconds": round(time.monotonic() - t0, 1)}
    st = load_json(out_state, {}) or {}
    ls = st.get("last_status") or {}
    return {
        "ok": rc == 0,
        "rc": rc,
        "seconds": round(time.monotonic() - t0, 1),
        "budget_s": round(budget, 1),
        "target_date": ls.get("target_date"),
        "as_of": ls.get("as_of"),
        "signal_date": ls.get("signal_date"),
        "new_signals": ls.get("new_signals"),
        "entries": ls.get("entries"),
        "settled": ls.get("settled"),
        "bars_fetched": ls.get("bars_fetched"),
        "bars_incomplete": ls.get("bars_incomplete"),
        "data_gate": ls.get("data_gate"),
        "coverage": ls.get("coverage"),
        "gap_dates": ls.get("gap_dates"),
        "supply_fetched": ls.get("supply_fetched"),
        "errors": ls.get("errors") or [],
        "stats": st.get("stats", {}),
    }


def run_kr_vcp_daily(elapsed):
    """KR_VCP(일봉 변동성 축소 돌파) 전진검증을 갱신하고 요약을 돌려준다.

    스크립트 안에 '새 일봉이 없으면 즉시 종료'하는 하루 1회 가드가 있어, 장 마감 후
    여러 번 불러도 첫 실행만 수집·채점하고 나머지는 0.4초 no-op 이다.
    60초 셸 상한을 넘지 않도록 남은 시간에서 예산을 깎아 넘긴다(실패해도 check 흐름은 막지 않음).
    """
    check_dir = Path(os.environ.get("CHECK_DIR") or str(Path.cwd()))
    ws = check_dir.resolve().parent.parent
    script = ws / "research" / "forward_tracker_kr_vcp.py"
    out_state = check_dir / "state" / "forward_trades_kr_vcp.json"
    if not script.exists():
        return {"ok": False, "error": "script_missing"}
    remain = max(6.0, 54.0 - float(elapsed or 0))
    budget = max(2.0, min(24.0, remain - 4.0))
    t0 = time.monotonic()
    try:
        import subprocess
        with open(check_dir / "state" / "kr_vcp_daily.log", "w", encoding="utf-8") as fh:
            proc = subprocess.run(
                [sys.executable, str(script), "--mode", "daily",
                 "--state-dir", str(check_dir / "state"),
                 "--budget", "%.1f" % budget, "--quiet"],
                cwd=str(ws), stdout=fh, stderr=subprocess.STDOUT, timeout=remain,
            )
        rc = proc.returncode
    except Exception as exc:
        return {"ok": False, "error": type(exc).__name__, "seconds": round(time.monotonic() - t0, 1)}
    st = load_json(out_state, {}) or {}
    ls = st.get("last_status") or {}
    stats = st.get("stats") or {}
    return {
        "ok": rc == 0,
        "rc": rc,
        "seconds": round(time.monotonic() - t0, 1),
        "budget_s": round(budget, 1),
        "as_of": ls.get("as_of"),
        "new_signals": ls.get("new_signals"),
        "fills": ls.get("fills"),
        "settled": ls.get("settled"),
        "note": ls.get("note"),
        "pending": ls.get("pending"),
        "open": ls.get("open"),
        "errors": ls.get("errors") or [],
        "stats": {k: stats.get(k) for k in ("signals_detected", "entries", "n_closed", "wins",
                                            "losses", "win_rate", "avg_pnl_pct")},
    }



def record_receipts(conn, rows, key_idx, ts_idx, ts_parser=None):
    """31차 P0-3: 봉별 **최초 수신 시각**을 남긴다(Shadow 지연 계측의 유일한 실측 근거).

    · `INSERT OR IGNORE` 라 이미 있는 봉은 최초 수신 시각을 덮어쓰지 않는다.
    · SAVEPOINT 로 감싸 수집 본류(봉 적재·commit)에 절대 영향을 주지 않는다.
    · 최근 3일만 보관한다(원장 크기 억제). 실패해도 조용히 넘어간다.
    """
    if not rows:
        return 0
    try:
        now_ts = int(time.time())
        cut = now_ts - 3 * 86400
        pairs = []
        for r in rows:
            try:
                t = int(ts_parser(r[ts_idx])) if ts_parser else int(r[ts_idx])
            except Exception:
                continue
            if t >= cut:
                pairs.append((r[key_idx], t, now_ts))
        if not pairs:
            return 0
        conn.execute("SAVEPOINT br")
        conn.executemany("INSERT OR IGNORE INTO bar_receipts (%s, bar_ts, received_at) VALUES (?, ?, ?)"
                         % 'symbol', pairs)
        conn.execute("RELEASE br")
        return len(pairs)
    except Exception:
        try:
            conn.execute("ROLLBACK TO br")
            conn.execute("RELEASE br")
        except Exception:
            pass
        return 0

def init_db(conn):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS candles_1m (
            symbol TEXT NOT NULL,
            ts_utc INTEGER NOT NULL,
            ts_kst TEXT NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL,
            PRIMARY KEY (symbol, ts_utc)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fetch_log (
            symbol TEXT PRIMARY KEY,
            name TEXT,
            market TEXT,
            last_fetched_at TEXT,
            status TEXT NOT NULL,
            error_msg TEXT,
            candles_saved INTEGER DEFAULT 0
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS bar_receipts (
            symbol TEXT NOT NULL,
            bar_ts INTEGER NOT NULL,
            received_at INTEGER NOT NULL,
            PRIMARY KEY(symbol, bar_ts)
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS ix_bar_receipts_at ON bar_receipts(received_at)")
    # A248 P1: 커버리지를 봉 전체 스캔 대신 이 표로 센다 — (KST 일자, 종목)마다 그날 넣은 봉의 최초·최종 시각.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS session_symbols (
            day TEXT NOT NULL,
            symbol TEXT NOT NULL,
            first_ts INTEGER NOT NULL,
            last_ts INTEGER NOT NULL,
            updated_at INTEGER,
            PRIMARY KEY(day, symbol)
        )
    """)
    # A248 P1: ts 단독 인덱스를 지운 뒤에도 MIN/MAX(ts_utc) 를 O(1) 로 읽기 위한 1행 메타.
    conn.execute("CREATE TABLE IF NOT EXISTS db_meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.commit()


def record_session_symbols(conn, rows):
    """(KST 일자, 종목) 요약 upsert — scan_coverage 의 '봉 보유' 판정을 표 조회(수 ms)로 만든다.

    A248 P1: 종전 커버리지는 `COUNT(DISTINCT symbol) … WHERE ts_utc>=?` 였고 이 인덱스가 있어야 0.2초,
    없으면 콜드에서 5.7~13.8초였다. 그래서 인덱스를 지우는 대신 이 표를 함께 유지한다.
    값은 '그날 그 종목 봉의 최초·최종 시각'이라 세션 창 판정에 그대로 쓸 수 있다.
    """
    if not rows:
        return 0
    now_ep = int(time.time())
    agg = {}
    for r in rows:
        try:
            t = int(r[1])
            sym = r[0]
        except Exception:
            continue
        day = datetime.fromtimestamp(t, tz=KST).strftime("%Y-%m-%d")
        cur = agg.get((day, sym))
        if cur is None:
            agg[(day, sym)] = [t, t]
        else:
            if t < cur[0]:
                cur[0] = t
            if t > cur[1]:
                cur[1] = t
    if not agg:
        return 0
    try:
        conn.executemany(
            """INSERT INTO session_symbols (day, symbol, first_ts, last_ts, updated_at)
               VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(day, symbol) DO UPDATE SET
                 first_ts=MIN(session_symbols.first_ts, excluded.first_ts),
                 last_ts=MAX(session_symbols.last_ts, excluded.last_ts),
                 updated_at=excluded.updated_at""",
            [(d, s, a[0], a[1], now_ep) for (d, s), a in agg.items()],
        )
    except Exception:
        # 이 표는 커버리지 계산용 보조 정보다 — 실패해도 종목 수집을 실패로 만들지 않는다.
        # (다음 회차가 같은 종목을 다시 방문해 upsert 하므로 스스로 회복된다)
        return 0
    return len(agg)


def bump_meta_max_ts(conn, rows):
    """db_meta['max_ts_utc'] 를 지금까지 본 최대 봉 시각으로 올린다(내려가지 않는다).

    A248 P1: ts 인덱스를 지우면 `SELECT MAX(ts_utc)` 가 전 구간 스캔(콜드 실측 10.3초)이 된다.
    대시보드(`export_dashboard_json`, 예산 1.0초)·감시(`monitor_research`)가 이 값을 먼저 읽는다.
    """
    if not rows:
        return
    try:
        mx = max(int(r[1]) for r in rows)
    except Exception:
        return
    try:
        conn.execute(
            """INSERT INTO db_meta (key, value) VALUES ('max_ts_utc', ?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value
               WHERE CAST(excluded.value AS INTEGER) > CAST(db_meta.value AS INTEGER)""",
            (str(mx),),
        )
    except Exception:
        pass


def ensure_ts_support(conn):
    """A248 P1·P2: WAL 전환 · session_symbols 1회 백필 · ts 단독 인덱스 정리.

    근거(12-08 A248 실측, 운영 DB 사본):
      · 1,801행 전량 재수집 = delete·1회 커밋 11.90초 → WAL·200행 3.79초 → WAL·200행·ts 인덱스 없음 0.18초.
      · delete 저널이면 커버리지·대시보드의 전 구간 스캔(콜드 5~14초)이 **쓰기를 막는다** → WAL 이 필요하다.
      · ts 인덱스가 쓰기 비용의 대부분이라 지우고, 대체물(session_symbols·db_meta)을 함께 유지한다.
    반환값은 회차 상태(`scan_coverage_round.json`)에 그대로 싣는다.
    """
    out = {"journal_mode": None, "ts_index_present": None, "ts_index_dropped": False,
           "session_symbols_rows": None, "session_symbols_days": None, "backfilled": False,
           "errors": []}
    try:
        jm = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        if jm != "wal":
            jm = str(conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]).lower()
        conn.execute("PRAGMA synchronous=NORMAL")
        out["journal_mode"] = jm
    except Exception as exc:
        out["errors"].append("wal %s: %s" % (type(exc).__name__, exc))
    try:
        done = conn.execute("SELECT value FROM db_meta WHERE key='session_symbols_bootstrapped'").fetchone()
    except Exception:
        done = None
    if not done:
        try:
            t0 = time.monotonic()
            conn.execute(
                """INSERT OR REPLACE INTO session_symbols (day, symbol, first_ts, last_ts, updated_at)
                   SELECT strftime('%Y-%m-%d', ts_utc, 'unixepoch', '+9 hours'), symbol,
                          MIN(ts_utc), MAX(ts_utc), ?
                   FROM candles_1m GROUP BY 1, 2""",
                (int(time.time()),),
            )
            n, d = conn.execute("SELECT COUNT(*), COUNT(DISTINCT day) FROM session_symbols").fetchone()
            mn = conn.execute("SELECT MIN(ts_utc), MAX(ts_utc) FROM candles_1m").fetchone()
            for k, v in (("session_symbols_bootstrapped", datetime.now(KST).isoformat(timespec="seconds")),
                         ("min_ts_utc", str(mn[0]) if mn and mn[0] is not None else ""),
                         ("max_ts_utc", str(mn[1]) if mn and mn[1] is not None else "")):
                conn.execute("""INSERT INTO db_meta (key, value) VALUES (?, ?)
                                ON CONFLICT(key) DO UPDATE SET value=excluded.value""", (k, v))
            conn.commit()
            out.update(session_symbols_rows=n, session_symbols_days=d, backfilled=True,
                       backfill_seconds=round(time.monotonic() - t0, 2))
        except Exception as exc:
            out["errors"].append("backfill %s: %s" % (type(exc).__name__, exc))
    try:
        idx = [str(r[1]) for r in conn.execute("PRAGMA index_list(candles_1m)")]
        out["ts_index_present"] = "ix_candles_1m_ts" in idx
        if out["ts_index_present"]:
            conn.execute("DROP INDEX IF EXISTS ix_candles_1m_ts")
            conn.commit()
            out["ts_index_dropped"] = True
            out["ts_index_present"] = False
    except Exception as exc:
        out["errors"].append("drop_index %s: %s" % (type(exc).__name__, exc))
    return out


try:
    if PENDING_PATH.exists():
        pending = load_json(PENDING_PATH, None)
        if isinstance(pending, dict) and pending:
            print(json.dumps(pending, ensure_ascii=False))
            sys.exit(0)

    now = datetime.now(KST)
    today_str = now.strftime("%Y-%m-%d")
    hm = (now.hour, now.minute)
    # KR_CHECK_TEST_POSTCLOSE=1 : 장마감 갱신 경로를 수동 검증할 때만 쓰는 테스트 스위치
    test_postclose = os.environ.get("KR_CHECK_TEST_POSTCLOSE") == "1"
    # 2026-11-24 82차 트랙A: '장 시작 전'과 '거래일 휴장'을 수집 실패와 구분해 기록한다.
    #   종전에는 weekday<5 만 봐서 KRX 공휴일에도 수집을 시도했고, 그 실패가 수집 장애처럼 남았다.
    #   거래소 캘린더(research/krx_calendar.py)를 읽어 못 읽으면 종전 동작으로 폴백한다.
    try:
        sys.path.insert(0, str(Path(DB_PATH).resolve().parents[3] / "research"))
        from krx_calendar import is_trading_day  # noqa: E402
        trading_day = bool(is_trading_day(today_str))
    except Exception:
        trading_day = True
    in_session = (not test_postclose) and trading_day and ((9, 0) <= hm <= (15, 45))
    postclose_window = test_postclose or (trading_day and ((15, 46) <= hm <= (16, 15)))
    try:
        if not trading_day:
            session_state = "holiday"
        elif hm < (9, 0):
            session_state = "preopen"
        elif hm <= (15, 45):
            session_state = "in_session"
        else:
            session_state = "postclose"
        save_json(STATE_DIR / "session_state.json",
                  {"date": today_str, "state": session_state, "hm": "%02d:%02d" % hm,
                   "trading_day": trading_day, "checked_at": now.isoformat(timespec="seconds")})
    except Exception:
        pass

    hist = load_json(HIST_PATH, {"prev_snapshot": {}, "prev_time": None, "last_report_slot": None, "last_reported_surges": 0})
    patterns = load_json(PATTERNS_PATH, {"surges": []})

    if not in_session:
        # --- KR_VCP (일봉 변동성 축소 돌파) 전진검증: 15:45 이후 매 실행 시도 ---
        # 스크립트 내부 가드가 있어 새 일봉이 없으면 네트워크 0회·0.4초 no-op 이다.
        # postclose_window(15:46~16:15) 밖에서도 돌려, 봉 확정이 늦은 날을 다음 실행이 이어받는다.
        kr_vcp = None
        krs16 = None
        if test_postclose or ((now.weekday() < 5) and (hm >= (15, 45))):
            kr_vcp = run_kr_vcp_daily(time.monotonic() - START_MONO)
        # --- KR_S16 (일봉 수급 눌림목 20거래일 스윙) 전진검증: 15:46 이후 매 회차 ---
        # P0-1: 하루 1회로 묶어 두면 소급 적재가 한 회차 예산에 걸렸을 때 그날 복구가 멈춘다.
        # 스크립트가 목표일(영업일 캘린더)과 결측일 커버리지를 스스로 판정하고, 남은 수집은
        # 다음 회차가 이어받는다. 이미 끝난 뒤 실행은 0.3초 no-op.
        if test_postclose or ((now.weekday() < 5) and (hm >= (15, 46))):
            krs16 = run_kr_s16_daily(time.monotonic() - START_MONO)
        if postclose_window and (test_postclose or hist.get("last_postclose_date") != today_str):
            hist["last_postclose_date"] = today_str
            save_json(HIST_PATH, hist)
            if krs16 is None:
                krs16 = run_kr_s16_daily(time.monotonic() - START_MONO)
            conn = sqlite3.connect(DB_PATH)
            db_tot, db_syms = conn.execute("SELECT COALESCE(SUM(candles_saved), 0), COUNT(CASE WHEN candles_saved > 0 THEN 1 END) FROM fetch_log").fetchone()
            err_cnt = conn.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0]
            conn.close()
            report = {
                "timestamp": now.strftime("%Y-%m-%d %H:%M KST"),
                "postclose_due": True,
                "total_surge_samples": len(patterns["surges"]),
                "db_1m_summary": {
                    "total_candles": db_tot,
                    "symbols_with_data": db_syms,
                    "fetch_errors": err_cnt,
                },
                "kr_s16": krs16,
                "kr_vcp": kr_vcp,
            }
            save_json(PENDING_PATH, report)
            print(json.dumps(report, ensure_ascii=False))
            sys.exit(0)
        sys.exit(1)

    now_utc_ts = int(datetime.now(timezone.utc).replace(second=0, microsecond=0).timestamp())

    # Collect ALL KOSPI & KOSDAQ stocks via parallel marketValue pagination (~2,500+ pure stocks in ~6s)
    universe = {}
    tasks = [("KOSPI", ".KS", p) for p in range(1, 28)] + [("KOSDAQ", ".KQ", p) for p in range(1, 22)]
    # 91차: 대상·제외를 숫자로 남긴다(3시장 공통 표기용). listed_raw = 원천 목록 행 수.
    univ_listed_raw = 0
    univ_excluded = {"non_code": 0, "price_under_1000": 0, "etf_etn_spac_pref": 0}

    def fetch_page(args):
        mkt, suffix, page = args
        url = f"https://m.stock.naver.com/api/stocks/marketValue/{mkt}?page={page}&pageSize=100"
        try:
            data = fetch_json(url)
            return mkt, suffix, data.get("stocks", [])
        except Exception:
            return mkt, suffix, []

    with ThreadPoolExecutor(max_workers=8) as ex:
        for mkt, suffix, stocks in ex.map(fetch_page, tasks):
            for s in stocks:
                code = s.get("itemCode")
                univ_listed_raw += 1
                if not code or not code.isdigit():
                    univ_excluded["non_code"] += 1
                    continue
                price = parse_num(s.get("closePrice"))
                if price < 1000:
                    univ_excluded["price_under_1000"] += 1
                    continue
                name = (s.get("stockName") or "").strip()
                if any(k in name for k in ("ETN", "ETF", "스팩", "인버스", "레버리지", "선물")) or name.endswith(("우", "우B", "우(전환)")):
                    univ_excluded["etf_etn_spac_pref"] += 1
                    continue
                chg_pct = parse_num(s.get("fluctuationsRatio"))
                vol_val = parse_num(s.get("accumulatedTradingValue"))
                universe[code] = {
                    "code": code,
                    "yahoo_sym": f"{code}{suffix}",
                    "name": s.get("stockName", code),
                    "market": mkt,
                    "price": price,
                    "chg_pct": chg_pct,
                    "trade_val": vol_val,
                }

    if not universe:
        raise ValueError("empty KR stock universe")
    t_universe_s = round(time.monotonic() - START_MONO, 2)   # 91차: 선행비용 계측(순환 가능 시간 설명용)

    # 실시간 핫종목 목록은 Track 1(급등 감지) 뒤에서 만든다 — 아래 참조.

    # Track 1: 15m snapshot surge detection across ALL KOSPI/KOSDAQ stocks
    prev_snap = hist.get("prev_snapshot", {})
    surge_codes_now = []
    if prev_snap:
        for code, cur in universe.items():
            if code in prev_snap:
                prev = prev_snap[code]
                if prev["price"] >= 1000:
                    jump = (cur["price"] / prev["price"] - 1.0) * 100.0
                    if jump >= 5.0:
                        surge_codes_now.append(code)
                        patterns["surges"].append({
                            "code": code,
                            "name": cur["name"],
                            "market": cur["market"],
                            "detected_at": now.isoformat(),
                            "jump_pct_since_prev": round(jump, 2),
                            "prev_price": prev["price"],
                            "cur_price": cur["price"],
                            "pre_day_chg_pct": prev["chg_pct"],
                            "cur_day_chg_pct": cur["chg_pct"],
                        })
    patterns["surges"] = patterns["surges"][-300:]
    save_json(PATTERNS_PATH, patterns)

    # Track 1.5 대상: 네이버 분봉 실시간 보강 목록(기존 47 → 최대 170종목).
    # 야후 한국 1분봉은 약 20분 지연 + 종목당 순환 주기 때문에 '최근 15분' 신호 창이
    # 비어 KR_S3가 구조적으로 신호를 낼 수 없다. 그래서 신호가 실제로 나올 수 있는
    # 종목(보유·대기 → 방금/오늘 급등 → 거래대금 상위 → 상승률 상위)만 네이버로 매 실행
    # 보강하고, forward_tracker도 315만 봉 풀스캔 대신 이 파일을 먼저 본다(파일 순서 = 우선순위).
    hot_infos, hot_seen = [], set()

    def push_hot(info, why):
        if not info or len(hot_infos) >= NAVER_MAX:
            return
        code = info["code"]
        if code in hot_seen:
            return
        hot_seen.add(code)
        item = dict(info)
        item["why"] = why
        hot_infos.append(item)

    kr3_state = load_json(STATE_DIR / "forward_trades.json", {}) or {}
    for bucket in ("open", "pending"):
        for tr in kr3_state.get(bucket, []) or []:
            push_hot(universe.get(str(tr.get("symbol") or "").split(".")[0]), "보유·대기")
    for code in surge_codes_now[:NAVER_SURGE_N]:
        push_hot(universe.get(code), "방금 급등")
    today_surges = [s for s in patterns["surges"]
                    if str(s.get("detected_at") or "").startswith(today_str)]
    for s in reversed(today_surges[-NAVER_SURGE_N:]):
        push_hot(universe.get(str(s.get("code") or "")), "오늘 급등")
    # 상승률 상위를 거래대금 상위보다 **먼저** 넣어 자리를 보장한다(급등 종목이 거래대금 컷에 밀리지 않게).
    for info in sorted(universe.values(), key=lambda v: -v["chg_pct"])[:NAVER_MOVER_N]:
        push_hot(info, "상승률")
    for info in sorted(universe.values(), key=lambda v: -v["trade_val"])[:NAVER_TURNOVER_N]:
        push_hot(info, "거래대금")

    # Track 2: Prioritized 1m candle collection (newly surged stocks first, then full-market rotation)
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    # 2026-11-24 82차 트랙A: 장중 연구·검증 스크립트가 같은 DB를 길게 읽으면(SQLite rollback journal은
    # 읽는 트랜잭션이 쓰기를 막는다) 이 수집기가 5초 기본 대기 후 `database is locked`로 죽었다
    # (09:59·10:02·10:11 3연속 실패). 쓰기 대기를 30초로 늘려 한 회차 안에서 흡수한다.
    # A248(12-08): 저널을 WAL 로 바꿔 읽기/쓰기 직렬화 자체를 없앴다(ensure_ts_support).
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.execute("PRAGMA busy_timeout=30000")
    init_db(conn)
    ts_support = ensure_ts_support(conn)

    # Track 1.5: 실시간 핫종목 1분봉 보강(네이버) — 지연 없는 봉을 넣어야 신호가 산다.
    def fetch_naver_minutes(info):
        code = info["code"]
        data = fetch_json(f"https://api.stock.naver.com/chart/domestic/item/{code}/minute?timeframe=minute",
                          timeout=NAVER_TIMEOUT_SEC)
        rows = []
        if not isinstance(data, list):
            return rows
        ysym = info["yahoo_sym"]
        for bar in data:
            ldt = bar.get("localDateTime")
            o = bar.get("openPrice")
            h = bar.get("highPrice")
            l = bar.get("lowPrice")
            c = bar.get("currentPrice")
            v = bar.get("accumulatedTradingVolume")
            if not ldt or None in (o, h, l, c):
                continue
            dt = datetime.strptime(ldt, "%Y%m%d%H%M%S").replace(tzinfo=KST)
            t = int(dt.timestamp())
            if t >= now_utc_ts:
                continue
            rows.append((ysym, t, dt.strftime("%Y-%m-%dT%H:%M:%S"),
                         float(o), float(h), float(l), float(c), float(v or 0)))
        return rows

    naver_syms = 0
    naver_rows = 0
    naver_errors = 0
    naver_skipped = 0
    t_naver = time.monotonic()
    if hot_infos:
        # 한 번에 전부 제출하고 끝난 것부터 거둔다. 20개씩 끊어 map 으로 기다리면
        # 묶음마다 "가장 느린 1건"을 기다려 190종목이 11초까지 늘어졌다(실측).
        ex = ThreadPoolExecutor(max_workers=NAVER_WORKERS)
        futs = {ex.submit(fetch_naver_minutes, info): info for info in hot_infos}
        try:
            for fu in as_completed(futs, timeout=NAVER_BUDGET_SEC):
                if (time.monotonic() - START_MONO) > NAVER_WALL_CAP_SEC:
                    break     # A248 P3: 보강이 회차를 잡아먹지 않게 벽시계로 끊는다(남은 건 다음 회차)
                try:
                    rows = fu.result()
                except Exception:
                    naver_errors += 1
                    continue
                if not rows:
                    naver_errors += 1
                    continue
                conn.executemany(
                    "INSERT OR IGNORE INTO candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    rows,
                )
                record_receipts(conn, rows, 0, 1)
                record_session_symbols(conn, rows)
                bump_meta_max_ts(conn, rows)
                naver_syms += 1
                naver_rows += len(rows)
        except Exception:
            pass   # 예산 초과(TimeoutError) — 끝난 만큼만 쓰고 다음 회차에 이어받는다
        naver_skipped = sum(1 for fu in futs if not fu.done())
        ex.shutdown(wait=False, cancel_futures=True)
        conn.commit()
    naver_sec = round(time.monotonic() - t_naver, 2)
    t_after_naver_s = round(time.monotonic() - START_MONO, 2)   # 91차: 순환 시작 시각(=예산 잔여 설명)
    ROT_T0 = time.monotonic()   # A248 P3: 회전 예산은 **여기서부터** 센다(네이버·유니버스 시간 제외)
    why_counts = {}
    for i in hot_infos:
        why_counts[i["why"]] = why_counts.get(i["why"], 0) + 1
    save_json(HOT_LIST_PATH, {
        "generated_at": now.isoformat(),
        "symbols": [i["yahoo_sym"] for i in hot_infos],
        "targets": len(hot_infos),
        "by_reason": why_counts,
        "naver_realtime_symbols": naver_syms,
        "naver_realtime_rows": naver_rows,
        "naver_errors": naver_errors,
        "naver_skipped": naver_skipped,
        "naver_seconds": naver_sec,
    })

    sorted_codes = sorted(universe.keys())

    # ── 94차(2026-11-27): Yahoo 404 격리 ────────────────────────────────────────
    #  문제(11-27 실측): 상장폐지·티커변경 5종목이 404 를 계속 돌려준다. 실패한 종목은 last_visit
    #   이 갱신되지 않아 LRU 상 **매 회차 맨 앞**에서 재시도되고(11:34 회차 errors=3),
    #   fetch_log status='error' 도 계속 남아 커버리지·장애 지표(fetch_errors)를 오염시켰다.
    #  고침: 종목별 연속 404 를 세어 임계(3)에 닿으면 격리하고, 격리 중에는 **야후 요청을 보내지
    #   않는다**. 네이버 실시간 보강은 그대로 둔다(신규 상장·급등 종목의 실시간 봉은 계속 들어온다).
    #  격리는 영구가 아니다 — 1일 뒤 1회 재시도, 또 404 면 2·4·7일로 간격을 늘린다(최대 7일).
    #   성공하면 즉시 해제하고 fetch_log 는 status='ok' 로 돌아간다.
    #  fetch_log status 는 'quarantined' 로 바꾼다 — 오류 건수에서 빠지고, 재시도 근거(시각·횟수)는
    #   state/yahoo_404_quarantine.json 에 남는다(scan_coverage 가 이 파일을 읽어 표기한다).
    QUARANTINE_AFTER_404 = 3
    Q_RETRY_DAYS = (1, 2, 4, 7)
    quar = load_json(QUARANTINE_PATH, {})
    if not isinstance(quar, dict):
        quar = {}
    q_entries = quar.get("entries")
    if not isinstance(q_entries, dict):
        q_entries = {}
    if not isinstance(quar.get("released"), list):
        quar["released"] = []
    now_ep = int(time.time())

    def _q_retry_days(n):
        try:
            return Q_RETRY_DAYS[min(max(int(n) - 1, 0), len(Q_RETRY_DAYS) - 1)]
        except Exception:
            return Q_RETRY_DAYS[0]

    def _q_active(ent):
        """지금 격리 중인가(재시도 시각 전인가). 재시도 시각이 지나면 False → 이번 회차에 한 번 시도."""
        if not isinstance(ent, dict) or not ent.get("quarantined_epoch"):
            return False
        return now_ep < int(ent.get("retry_after_epoch") or 0)

    def _q_put(ysym, info, reason, bars=0, consecutive=None):
        """격리 등록/갱신 — 횟수에 따라 재시도 간격을 1·2·4·7일로 늘린다."""
        ent = q_entries.get(ysym) if isinstance(q_entries.get(ysym), dict) else {}
        ent.update({
            "symbol": ysym, "code": (info or {}).get("code") or ysym.split(".")[0],
            "name": (info or {}).get("name") or ent.get("name"),
            "market": (info or {}).get("market") or ent.get("market"),
            "reason": reason, "bars_held": int(bars or 0),
            "first_404_at": ent.get("first_404_at") or now.isoformat(timespec="seconds"),
            "last_404_at": now.isoformat(timespec="seconds"),
            "consecutive_404": (int(consecutive) if consecutive is not None
                                else int(ent.get("consecutive_404") or 0) + 1),
            "quarantine_count": int(ent.get("quarantine_count") or 0) + 1,
        })
        days = _q_retry_days(ent["quarantine_count"])
        ent.update({
            "quarantined_at": now.isoformat(timespec="seconds"),
            "quarantined_epoch": now_ep,
            "ttl_days": days,
            "retry_after_epoch": now_ep + days * 86400,
            "retry_after": datetime.fromtimestamp(now_ep + days * 86400, KST).isoformat(timespec="seconds"),
            "released_at": None,
        })
        q_entries[ysym] = ent
        try:
            conn.execute("UPDATE fetch_log SET status='quarantined', error_msg=? WHERE symbol=?",
                         ("yahoo_404_quarantined | attempts=%d | retry_after=%s"
                          % (ent["quarantine_count"], ent["retry_after"]), ysym))
            conn.commit()
        except Exception:
            pass
        return ent

    def _q_release(ysym):
        """성공(또는 유니버스 복귀 후 정상 수집) → 격리 해제. 해제 이력은 50건만 남긴다."""
        ent = q_entries.pop(ysym, None)
        if isinstance(ent, dict):
            quar["released"].append({
                "symbol": ysym, "name": ent.get("name"), "released_at": now.isoformat(timespec="seconds"),
                "quarantine_count": ent.get("quarantine_count"), "last_404_at": ent.get("last_404_at")})
            quar["released"] = quar["released"][-50:]
            return True
        return False

    # 기존 오류 잔존분 부트스트랩 — 마지막 시도가 404 인 종목을 격리 카운터에 올린다.
    #   · 봉 0(한 번도 못 받음) → 관측된 404 1회 + 봉 0 으로 바로 격리(재시도 1일 뒤, 사유 yahoo_404_no_bars).
    #   · 봉이 있는 종목 → 과거에 받은 적이 있으니 카운트만 1 로 두고, 연속 3회가 되면 격리한다.
    q_bootstrap = 0
    try:
        for sym, nm, msg, csaved, lf in conn.execute(
                "SELECT symbol, name, COALESCE(error_msg,''), COALESCE(candles_saved,0), last_fetched_at "
                "FROM fetch_log WHERE status='error' AND COALESCE(error_msg,'') LIKE '%404%'").fetchall():
            if sym in q_entries and _q_active(q_entries.get(sym)):
                continue
            saved_now = int(csaved or 0)
            if saved_now <= 0:
                try:
                    saved_now = int(conn.execute("SELECT COUNT(*) FROM candles_1m WHERE symbol=? LIMIT 1",
                                                 (sym,)).fetchone()[0])
                except Exception:
                    saved_now = int(csaved or 0)
            info_b = {"code": sym.split(".")[0], "name": nm, "market": None}
            ent = q_entries.get(sym) if isinstance(q_entries.get(sym), dict) else {}
            ent.update({"symbol": sym, "code": info_b["code"], "name": nm,
                        "reason": ("yahoo_404_no_bars" if saved_now <= 0 else "yahoo_404"),
                        "bars_held": saved_now,
                        "first_404_at": ent.get("first_404_at") or lf,
                        "last_404_at": ent.get("last_404_at") or lf,
                        "consecutive_404": max(1, int(ent.get("consecutive_404") or 0)),
                        "bootstrapped_from": "fetch_log(status=error,404,bars=%d)" % saved_now})
            q_entries[sym] = ent
            if saved_now <= 0:
                _q_put(sym, info_b, "yahoo_404_no_bars", 0, consecutive=ent["consecutive_404"])
            q_bootstrap += 1
    except Exception:
        pass

    q_set = set(s for s in (universe[c]["yahoo_sym"] for c in sorted_codes) if _q_active(q_entries.get(s)))
    q_skipped = sorted(q_set)
    rotation_codes = [c for c in sorted_codes if universe[c]["yahoo_sym"] not in q_set]
    if not rotation_codes:                      # 전부 격리되는 비정상 상황에서는 종전대로 전 종목 순환
        rotation_codes = list(sorted_codes)
        q_set = set()
        q_skipped = []

    cursor = load_json(CURSOR_PATH, {"next_idx": 0, "total_cycles": 0})
    idx = cursor.get("next_idx", 0) % len(rotation_codes)
    cycles = cursor.get("total_cycles", 0)
    processed = 0
    errors = 0
    errors_404 = 0          # 94차: 이번 회차 404 건수(격리 판정 근거)
    q_new = 0               # 94차: 이번 회차 새로 격리된 종목 수
    q_new_syms = []         # 94차: 이번 회차 격리된 종목(야후 전면 장애 시 롤백용)
    q_released = 0          # 94차: 재시도 성공으로 해제된 종목 수
    # ── 91차: 순환 원장 + 미처리 우선(최근 미방문 종목 먼저) ──────────────────────
    # 문제: 11-24 13:43 이후 회차당 방문이 82→15~18개로 줄자 하루 순환이 끝나지 않아
    #   3,210 종목 중 1,758개(54.8%)가 그날 한 번도 방문되지 않았다(91차 트랙B 2.2).
    # 고침: 종목별 마지막 방문 시각을 원장에 두고, 회차마다 **오래 안 간 종목부터** 돈다.
    #   그러면 오늘 미처리 종목이 다음 회차의 맨 앞으로 오고, 예산이 모자란 날에도
    #   '방문한 종목만 다시 방문'하는 편중이 생기지 않는다. 회차 중 3초마다 부분 저장해
    #   60초 상한에 잘려도 처리 위치를 잃지 않는다.
    ledger = load_json(SCAN_LEDGER_PATH, {"day": today_str, "last_visit": {}})
    last_visit = ledger.get("last_visit") or {}
    ledger["day"] = today_str
    today_start_ep = int(datetime(now.year, now.month, now.day, tzinfo=KST).timestamp())
    rotation_order = sorted(rotation_codes, key=lambda s: (int(last_visit.get(s, 0) or 0), s))
    unprocessed_at_start = sum(1 for s in rotation_codes if int(last_visit.get(s, 0) or 0) < today_start_ep)
    round_visited = []
    _last_flush = 0.0

    # 지난 회차가 예산에 걸려 못 한 급등 우선 수집은 이번 회차 맨 앞에서 이어받는다.
    carry = [c for c in (cursor.get("pending_priority") or []) if c in universe]
    priority_queue = [c for c in dict.fromkeys(carry + list(surge_codes_now))
                      if universe[c]["yahoo_sym"] not in q_set][:PRIORITY_MAX]
    pq_idx = 0

    # 야후 1분봉 증분 수집: DB에 봉이 있는 종목은 '마지막 봉-2분 ~ 지금' 창만 요청한다
    # (range=5d 1,791봉 → 보통 2~40봉. 실측 요청당 0.087초·77KB → 0.058초·1.4KB).
    # 6시간 넘게 밀린 종목과 봉이 없는 신규 종목만 range=5d 로 전량 재수집한다(장기 구멍 방지).
    # 429 는 요청 간격을 두 배로 늘려 물러서고, 성공하면 0.12초로 되돌린다.
    yahoo_pause = 0.12
    yahoo_requests = 0
    yahoo_window = 0
    yahoo_full = 0
    yahoo_429 = 0
    # 2026-12-02 P0: 회차당 방문이 9~13종목으로 떨어진 원인은 **쓰기 잠금 대기**였다. 연구·채점 엔진이
    #   kr_1m.db 를 길게 읽는 동안 rollback journal 은 쓰기를 막고, 종목마다 commit 하면 commit 마다
    #   ~3초씩 기다린다. 실측(동일 조건 재현, 3초 읽기 트랜잭션 지속): 종목당 commit = 9종목·대기 27.0초 /
    #   3종목 = 24 / 6종목 = 48 / 10종목 = 90종목. 손실 위험은 "최대 COMMIT 에 묶인 미저장"이고,
    #   그 종목은 last_visit 에 기록되지 않아 다음 회차가 맨 앞에서 다시 받는다(복구 가능).
    #   → 8종목 단위로 commit 하고, 대기 시간을 회차 통계(state/scan_coverage_round.json)에 남긴다.
    #
    # A248(12-08) P2: 기준을 종목 수 → **행 수**로 바꿨다. 1,801행 전량 재수집에서 종목 1개 commit 은
    #   WAL 에서도 1,801행을 한 트랜잭션에 몰아 WAL·페이지 캐시를 크게 만든다(실측 200행 커밋 3.79초,
    #   종목 1회 커밋 11.90초의 잔여분도 이 몰림이다). 200행마다 커밋하고, 커밋된 종목만 방문 원장에 적는다.
    COMMIT_ROWS = 200
    pending_rows = 0
    pending_visits = []
    commit_wait_s = 0.0

    def parse_yahoo_rows(ysym, ydata):
        rows = []
        res = ydata["chart"]["result"][0]
        ts_list = res.get("timestamp") or []
        quote = res["indicators"]["quote"][0]
        opens = quote.get("open") or []
        highs = quote.get("high") or []
        lows = quote.get("low") or []
        closes = quote.get("close") or []
        vols = quote.get("volume") or []
        for t, o, h, l, c, v in zip(ts_list, opens, highs, lows, closes, vols):
            if t is None or t >= now_utc_ts:
                continue  # Exclude in-progress candle
            if None in (o, h, l, c):
                continue
            ts_kst = datetime.fromtimestamp(t, tz=KST).strftime("%Y-%m-%dT%H:%M:%S")
            rows.append((ysym, int(t), ts_kst, float(o), float(h), float(l), float(c), float(v or 0)))
        return rows

    while (pq_idx < len(priority_queue) or processed < len(rotation_order)) \
            and (time.monotonic() - ROT_T0) < TIME_BUDGET_SEC \
            and (time.monotonic() - START_MONO) < HARD_STOP_SEC:
        if pq_idx < len(priority_queue):
            code = priority_queue[pq_idx]
            pq_idx += 1
            is_priority = True
        else:
            code = rotation_order[processed]
            is_priority = False
        info = universe[code]
        ysym = info["yahoo_sym"]
        visit_ok = False
        last_bar = None
        try:
            rows = []
            last_bar = conn.execute(
                "SELECT MAX(ts_utc) FROM candles_1m WHERE symbol=?", (ysym,)).fetchone()[0]
            behind = (now_utc_ts - int(last_bar)) if last_bar else None
            windowed = behind is not None and behind <= YAHOO_GAP_FULL_SEC
            try:
                if windowed:
                    p1 = max(int(last_bar) - 120, now_utc_ts - YAHOO_GAP_FULL_SEC)
                    ydata = fetch_json(
                        "https://query1.finance.yahoo.com/v8/finance/chart/%s"
                        "?interval=1m&period1=%d&period2=%d" % (ysym, p1, now_utc_ts), timeout=5)
                    yahoo_requests += 1
                    yahoo_window += 1
                else:
                    ydata = fetch_json(
                        "https://query1.finance.yahoo.com/v8/finance/chart/%s"
                        "?range=%s&interval=1m" % (ysym, YAHOO_FALLBACK_RANGE), timeout=5)
                    yahoo_requests += 1
                    yahoo_full += 1
                rows = parse_yahoo_rows(ysym, ydata)
                # 창 응답이 비었는데 종목이 10분 이상 밀려 있으면 5d 로 1회 복구(구멍 방지)
                if not rows and windowed and behind > 600:
                    ydata = fetch_json(
                        "https://query1.finance.yahoo.com/v8/finance/chart/%s"
                        "?range=%s&interval=1m" % (ysym, YAHOO_FALLBACK_RANGE), timeout=5)
                    yahoo_requests += 1
                    rows = parse_yahoo_rows(ysym, ydata)
                if yahoo_pause > 0.12:
                    yahoo_pause = max(0.12, yahoo_pause * 0.5)
            except Exception as yh_exc:
                if isinstance(yh_exc, urllib.error.HTTPError) and getattr(yh_exc, "code", 0) == 429:
                    yahoo_429 += 1
                    yahoo_pause = min(1.0, yahoo_pause * 2)
                rows = fetch_naver_minutes(info)   # 네이버 분봉 폴백
                if not rows:
                    raise yh_exc

            if rows:
                conn.executemany(
                    "INSERT OR IGNORE INTO candles_1m (symbol, ts_utc, ts_kst, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    rows,
                )
                record_receipts(conn, rows, 0, 1)
                record_session_symbols(conn, rows)
                bump_meta_max_ts(conn, rows)
                pending_rows += len(rows)
            cnt = conn.execute("SELECT COUNT(*) FROM candles_1m WHERE symbol=?", (ysym,)).fetchone()[0]
            conn.execute(
                """INSERT INTO fetch_log (symbol, name, market, last_fetched_at, status, error_msg, candles_saved)
                   VALUES (?, ?, ?, ?, 'ok', NULL, ?)
                   ON CONFLICT(symbol) DO UPDATE SET
                     last_fetched_at=excluded.last_fetched_at,
                     status='ok', error_msg=NULL, candles_saved=excluded.candles_saved""",
                (ysym, info["name"], info["market"], now.isoformat(), cnt),
            )
            visit_ok = True
            pending_visits.append((ysym, code))
            if pending_rows >= COMMIT_ROWS:
                t_commit = time.monotonic()
                try:
                    conn.commit()
                except Exception:
                    pass      # 잠금이 30초를 넘긴 회차 — 종목 오류로 세지 않고 다음 배치/회차 끝에서 재시도
                commit_wait_s += time.monotonic() - t_commit
                if not conn.in_transaction:
                    pending_rows = 0
                    for _ys, _c in pending_visits:
                        round_visited.append(_ys)
                        last_visit[_c] = int(time.time())
                    pending_visits.clear()
            if ysym in q_entries and _q_release(ysym):   # 94차: 재시도 성공 → 격리 해제
                q_released += 1
        except Exception as ce:
            errors += 1
            http_code = getattr(ce, "code", 0) if isinstance(ce, urllib.error.HTTPError) else 0
            q_now = False
            if http_code == 404:
                # 94차: 404 는 종목 단위 영구 오류(상장폐지·티커변경) 후보다. 연속 3회면 격리한다.
                errors_404 += 1
                ent = q_entries.get(ysym) if isinstance(q_entries.get(ysym), dict) else {}
                if _q_active(ent):
                    pass                                  # 이미 격리 중(이 시점엔 올 일이 없음)
                elif ent.get("quarantined_epoch"):
                    # 재시도도 404 → 사유는 그대로 두고 간격만 2·4·7일로 늘린다.
                    _q_put(ysym, info, ent.get("reason") or "yahoo_404", 1 if last_bar else 0)
                    q_new += 1
                    q_new_syms.append(ysym)
                    q_now = True
                else:
                    ent["consecutive_404"] = int(ent.get("consecutive_404") or 0) + 1
                    ent.update(symbol=ysym, code=info.get("code"), name=info.get("name"),
                               market=info.get("market"), reason="yahoo_404",
                               first_404_at=ent.get("first_404_at") or now.isoformat(timespec="seconds"),
                               last_404_at=now.isoformat(timespec="seconds"),
                               bars_held=1 if last_bar else 0)
                    ent.setdefault("quarantine_count", 0)
                    q_entries[ysym] = ent
                    if int(ent["consecutive_404"]) >= QUARANTINE_AFTER_404 or not last_bar:
                        # 봉이 한 번도 없는 종목은 404 1회만으로도 격리(사유 no_bars) — 재시도는 1일 뒤.
                        _q_put(ysym, info, ("yahoo_404" if last_bar else "yahoo_404_no_bars"),
                               1 if last_bar else 0, consecutive=ent["consecutive_404"])
                        q_new += 1
                        q_new_syms.append(ysym)
                        q_now = True
            if not q_now:                      # 격리 등록은 _q_put 이 status='quarantined' 로 이미 적었다
                conn.execute(
                    """INSERT INTO fetch_log (symbol, name, market, last_fetched_at, status, error_msg)
                       VALUES (?, ?, ?, ?, 'error', ?)
                       ON CONFLICT(symbol) DO UPDATE SET
                         last_fetched_at=excluded.last_fetched_at,
                         status='error', error_msg=excluded.error_msg""",
                    (ysym, info["name"], info["market"], now.isoformat(), str(ce)[:200]),
                )
                conn.commit()

        if not is_priority:
            processed += 1
            if processed % len(rotation_codes) == 0:
                cycles += 1
        idx = processed % len(rotation_codes)
        # 방문 원장(last_visit)·round_visited 는 **커밋된 종목만** 적는다(배치 커밋과 정합).
        # 부분 저장(회차 도중 상한에 잘려도 처리 위치·방문 원장을 잃지 않게)
        _el = time.monotonic() - START_MONO
        if _el - _last_flush >= CURSOR_FLUSH_SEC:
            _last_flush = _el
            try:
                save_json(CURSOR_PATH, {
                    "next_idx": idx, "total_cycles": cycles, "order_mode": "lru",
                    "universe_size": len(rotation_codes),
                    "universe_full": len(sorted_codes),
                    "quarantined_skipped": len(q_skipped),
                    "last_batch_processed": processed, "last_batch_errors": errors,
                    "last_yahoo_requests": yahoo_requests, "last_yahoo_window": yahoo_window,
                    "last_yahoo_full": yahoo_full, "last_yahoo_429": yahoo_429,
                    "last_naver_targets": len(hot_infos), "last_naver_symbols": naver_syms,
                    "last_naver_seconds": naver_sec, "last_run_at": now.isoformat(),
                    "partial": True, "elapsed_s": round(_el, 1),
                    "pending_priority": priority_queue[pq_idx:],
                })
                save_json(SCAN_LEDGER_PATH, {"day": today_str, "last_visit": last_visit,
                                             "saved_at": now.isoformat(), "partial": True})
            except Exception:
                pass
        time.sleep(yahoo_pause)

    if pending_rows:
        t_commit = time.monotonic()
        try:
            conn.commit()
        except Exception:
            pass
        commit_wait_s += time.monotonic() - t_commit
        pending_rows = 0
    if not conn.in_transaction:
        for _ys, _c in pending_visits:
            round_visited.append(_ys)
            last_visit[_c] = int(time.time())
        pending_visits.clear()

    db_tot, db_syms = conn.execute("SELECT COALESCE(SUM(candles_saved), 0), COUNT(CASE WHEN candles_saved > 0 THEN 1 END) FROM fetch_log").fetchone()

    # ── 94차 안전장치: 야후 전면 장애(모든 요청이 404) 오탑 방지 ────────────────────
    #  한 회차 404 가 (요청의 20% 이상 이고 10건 이상)이면 종목별 사유가 아니라 야후 측 문제로 본다.
    #  이때 이번 회차에 새로 격리한 종목은 되돌리고(fetch_log status='error' 로 복구, 카운터만 유지)
    #  커버리지에 mass_404_guard=true 를 남긴다 — 다음 회차에 정상 판정한다.
    q_mass_guard = False
    try:
        if q_new_syms and errors_404 >= max(10, int(0.2 * max(1, yahoo_requests))):
            q_mass_guard = True
            for _sym in q_new_syms:
                _ent = q_entries.get(_sym)
                if isinstance(_ent, dict):
                    for _k in ("quarantined_epoch", "quarantined_at", "retry_after", "retry_after_epoch", "ttl_days"):
                        _ent.pop(_k, None)
                    _ent["quarantine_count"] = max(0, int(_ent.get("quarantine_count") or 0) - 1)
                    _ent["mass_404_rollback_at"] = now.isoformat(timespec="seconds")
                try:
                    conn.execute("UPDATE fetch_log SET status='error', error_msg=? WHERE symbol=?",
                                 ("HTTP Error 404: Not Found (mass-404 guard)", _sym))
                    conn.commit()
                except Exception:
                    pass
            q_new = 0
    except Exception:
        pass

    # ── 94차: 유니버스 밖 404 잔존 정리 + 격리 파일 저장 ────────────────────────────
    #  네이버 유니버스에서 뺄진 종목(상장폐지 등)은 순환에서 영원히 방문되지 않으므로
    #  마지막 status='error' 만 fetch_errors 를 계속 올린다(11-27 실측 214610.KQ·121800.KQ).
    #  이런 잔존 오류만 격리로 옮기고(사유 out_of_universe_404), 재시도는 보통 기간(1일) 뒤로 둔다.
    q_out_of_universe = 0
    try:
        uni_syms = set(universe[c]["yahoo_sym"] for c in sorted_codes)
        stale = conn.execute(
            "SELECT symbol, name, COALESCE(candles_saved,0), last_fetched_at FROM fetch_log "
            "WHERE status='error' AND COALESCE(error_msg,'') LIKE '%404%'").fetchall()
        for sym, nm, csaved, lf in stale:
            if sym in uni_syms or _q_active(q_entries.get(sym)):
                continue
            ent = {"symbol": sym, "code": sym.split(".")[0], "name": nm, "market": None,
                   "first_404_at": lf, "last_404_at": lf,
                   "consecutive_404": QUARANTINE_AFTER_404, "quarantine_count": 0,
                   "bars_held": int(csaved or 0)}
            q_entries[sym] = ent
            _q_put(sym, {"code": ent["code"], "name": nm, "market": None}, "out_of_universe_404",
                   int(csaved or 0))
            q_out_of_universe += 1
    except Exception:
        pass

    err_cnt = conn.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0]
    q_cnt = conn.execute("SELECT COUNT(*) FROM fetch_log WHERE status='quarantined'").fetchone()[0]
    conn.close()

    try:
        q_active_now = {s: e for s, e in q_entries.items() if _q_active(e)}
        queued = {}
        for s, e in q_active_now.items():
            queued[e.get("reason") or "unknown"] = queued.get(e.get("reason") or "unknown", 0) + 1
        quar.update({
            "updated_at": now.isoformat(timespec="seconds"),
            "threshold_consecutive_404": QUARANTINE_AFTER_404,
            "retry_days_ladder": list(Q_RETRY_DAYS),
            "entries": q_entries,
            "active_count": len(q_active_now),
            "active_symbols": sorted(q_active_now),
            "active_by_reason": queued,
            "skipped_this_round": q_skipped,
            "note": ("야후 404 격리 — 봉 0 종목은 404 1회로, 봉이 있던 종목은 연속 %d회 404 로 등록. "
                     "재시도 간격 1·2·4·7일(최대 7일). 격리 중에도 네이버 실시간 보강은 계속 돌아 "
                     "급등 종목 봉은 들어온다. 이 파일은 collect 라운드가 끝날 때마다 원자적으로 재기입된다."
                     % QUARANTINE_AFTER_404),
        })
        save_json(QUARANTINE_PATH, quar)
    except Exception:
        pass

    save_json(CURSOR_PATH, {
        "next_idx": idx,
        "total_cycles": cycles,
        "order_mode": "lru",
        "universe_size": len(rotation_codes),
        "universe_full": len(sorted_codes),
        "quarantined_skipped": len(q_skipped),
        "last_batch_processed": processed,
        "last_batch_errors": errors,
        "last_yahoo_requests": yahoo_requests,
        "last_yahoo_window": yahoo_window,
        "last_yahoo_full": yahoo_full,
        "last_yahoo_429": yahoo_429,
        "last_naver_targets": len(hot_infos),
        "last_naver_symbols": naver_syms,
        "last_naver_seconds": naver_sec,
        "last_run_at": now.isoformat(),
        "partial": False,
        "elapsed_s": round(time.monotonic() - START_MONO, 1),
        "pending_priority": priority_queue[pq_idx:],
        "round_visited": len(round_visited),
        "unprocessed_at_start": unprocessed_at_start,
        "t_universe_s": t_universe_s,
        "t_after_naver_s": t_after_naver_s,
    })
    save_json(SCAN_LEDGER_PATH, {"day": today_str, "last_visit": last_visit,
                                 "saved_at": now.isoformat(), "partial": False})

    # ── 3시장 공통 표기용 회차 커버리지: 대상·완료·제외·미처리를 숫자로 남긴다 ──
    #   (research/scan_coverage.py 가 이 파일과 3시장 수집기 상태를 한 형식으로 묶는다)
    try:
        visited_today = sum(1 for s in rotation_codes if int(last_visit.get(s, 0) or 0) >= today_start_ep)
        save_json(COVERAGE_ROUND_PATH, {
            "market": "KR",
            "kind": "scan_coverage_round",
            "date": today_str,
            "at": now.isoformat(timespec="seconds"),
            "target": len(rotation_codes),
            "universe": len(sorted_codes),
            "listed_raw": univ_listed_raw,
            "excluded": {"total": sum(univ_excluded.values()), "by_reason": univ_excluded},
            "quarantine": {
                "total": len(q_skipped),
                "file": "state/yahoo_404_quarantine.json",
                "reasons": ("yahoo_404_no_bars(봉 0 + 404 1회) / yahoo_404(연속 3회 404) / "
                            "out_of_universe_404(유니버스 밖 오류 잔존)"),
                "symbols": q_skipped,
                "details": {s: {"name": (q_entries.get(s) or {}).get("name"),
                              "reason": (q_entries.get(s) or {}).get("reason"),
                              "consecutive_404": (q_entries.get(s) or {}).get("consecutive_404"),
                              "retry_after": (q_entries.get(s) or {}).get("retry_after")}
                            for s in q_skipped},
                "new_this_round": q_new,
                "released_this_round": q_released,
                "mass_404_guard": q_mass_guard,
                "out_of_universe_moved": q_out_of_universe,
                "errors_404_this_round": errors_404,
                "note": ("격리 종목은 회차 재시도에서 빠진다(네이버 실시간 보강은 유지). "
                         "재시도는 1·2·4·7일 간격으로 자동 복귀 시도."),
            },
            "completed_today": visited_today,
            "unprocessed_today": max(0, len(rotation_codes) - visited_today),
            "coverage_pct": round(100.0 * visited_today / max(1, len(rotation_codes)), 1),
            "unprocessed_at_start": unprocessed_at_start,
            "round": {"visited": len(set(round_visited)), "priority": len(priority_queue),
                      "rotation": processed, "errors": errors,
                      "yahoo_requests": yahoo_requests, "yahoo_429": yahoo_429,
                      "naver_symbols": naver_syms, "naver_seconds": naver_sec,
                      "t_universe_s": t_universe_s, "t_after_naver_s": t_after_naver_s,
                      "commit_rows": COMMIT_ROWS, "commit_wait_s": round(commit_wait_s, 2),
                      "rotation_s": round(time.monotonic() - ROT_T0, 1)},
            "budget_s": TIME_BUDGET_SEC,
            "rotation_budget_s": TIME_BUDGET_SEC,
            "hard_stop_s": HARD_STOP_SEC,
            "ts_support": ts_support,
            "elapsed_s": round(time.monotonic() - START_MONO, 1),
            "source": "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh",
        })
    except Exception:
        pass

    slot_key = f"{today_str}-{now.hour:02d}-{now.minute // 30}"
    last_slot = hist.get("last_report_slot")
    last_surges = hist.get("last_reported_surges", 0)
    new_surges = len(patterns["surges"]) - last_surges
    report_due = (last_slot != slot_key) or (new_surges >= 6)

    if report_due:
        hist["last_report_slot"] = slot_key
        hist["last_reported_surges"] = len(patterns["surges"])

    hist["prev_time"] = now.isoformat()
    hist["prev_snapshot"] = {
        c: {"price": v["price"], "chg_pct": v["chg_pct"]}
        for c, v in universe.items()
    }
    save_json(HIST_PATH, hist)

    if report_due:
        report = {
            "timestamp": now.strftime("%Y-%m-%d %H:%M KST"),
            "universe_size": len(universe),
            "new_surges_since_last_report": max(0, new_surges),
            "total_surge_samples": len(patterns["surges"]),
            "realtime_topup": {
                "hot_symbols": len(hot_infos),
                "by_reason": why_counts,
                "naver_symbols_with_bars": naver_syms,
                "naver_rows": naver_rows,
                "naver_errors": naver_errors,
                "naver_skipped": naver_skipped,
                "naver_seconds": naver_sec,
            },
            "db_1m_summary": {
                "total_candles": db_tot,
                "symbols_with_data": db_syms,
                "completed_full_cycles": cycles,
                "fetch_errors": err_cnt,
                "fetch_quarantined": q_cnt,
            },
        }
        save_json(PENDING_PATH, report)
        print(json.dumps(report, ensure_ascii=False))
        sys.exit(0)

    sys.exit(1)

except Exception as error:
    print(f"KR stock check failed: {error}", file=sys.stderr)
    sys.exit(2)
PY

# Forward paper-trading track: 2026-11-19 3순위 개편으로 KR_S3(1승 2패 -3.31%)는 폐기.
#   장부는 state/archive/forward_trades_kr_s3_archived_20261119.json 으로 보관했다.
#   한국은 일봉 스윙 트랙(KR_S16·KR_VCP)만 남기고, 단타 트랙은 돌리지 않는다.
CHECK_RC=$?
CHECK_TG_STATE=""
CHECK_ELAPSED=0
if [ -n "$CHECK_T0" ]; then
    CHECK_ELAPSED=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))
fi

# ── 텔레그램 직송 (사용량 0원 모드, 2026-11-18) ────────────────────────────
# pending_report.json이 있으면 파이썬이 폰으로 직접 보낸다(AI 안 깨움).
#   · postclose_due(장마감 결산 15:46~16:15) → 83차 7-1: **텔레그램 발송 없이 04:00 종합 보고로 통합**
#                                            (본문은 research/.daily/absorbed_YYYYMMDD.jsonl 보관)
#   · 그 외(장중 30분 정기·급등)              → 발송 성공 시 pending 삭제 + quiet(exit 1)
#   · 발송 실패(설정·네트워크)                → pending 유지 → exit 0 폴백(AI가 앱에서 보고)
# 조용한 회차에서는 전진검증 트랙 체결·청산만 새로 생겼을 때 짧게 알린다.
# (대시보드 push는 업비트 check.sh가 5분마다 전 시장을 한 번에 올린다 — 중복 커밋 방지)
TG_RC=9
if [ -f "$CHECK_DIR/state/pending_report.json" ]; then
    timeout 8 python3 "$CHECK_DIR/../../research/telegram_reporter.py" --market kr \
        --state-dir "$CHECK_DIR/state" --daily-direct --delete-on-success >/dev/null 2>&1
    TG_RC=$?
elif [ "$CHECK_RC" -eq 1 ]; then
    timeout 8 python3 "$CHECK_DIR/../../research/telegram_reporter.py" --market kr \
        --events-only --state-dir "$CHECK_DIR/state" >/dev/null 2>&1
    TG_RC=$?
fi
if [ "$CHECK_RC" -eq 0 ] && { [ "$TG_RC" -eq 0 ] || [ ! -f "$CHECK_DIR/state/pending_report.json" ]; }; then
    CHECK_RC=1
    CHECK_TG_STATE=tg-sent
fi
# 무과금 하트비트: 조용한 회차까지 시각·상태(fired|quiet|rc=N)·소요초를 1줄 append.
# AI 호출 0. 이 블록은 어떤 경우에도 종료코드를 바꾸지 않는다(마지막 `|| true`).
CHECK_HB_STATE=quiet
if [ "$CHECK_RC" -eq 0 ]; then CHECK_HB_STATE=fired; fi
if [ "$CHECK_RC" -gt 1 ]; then CHECK_HB_STATE="rc=$CHECK_RC"; fi
if [ "$CHECK_TG_STATE" = "tg-sent" ]; then CHECK_HB_STATE=tg-sent; fi
CHECK_HB_NOW=$(TZ=Asia/Seoul date '+%s %Y-%m-%d %H:%M:%S KST %M' 2>/dev/null) || CHECK_HB_NOW="0 unknown KST 00"
CHECK_HB_REST=${CHECK_HB_NOW#* }
CHECK_HB_TS=${CHECK_HB_REST% *}
CHECK_HB_EPOCH=${CHECK_HB_NOW%% *}
CHECK_HB_ELAPSED=$(( CHECK_HB_EPOCH - ${CHECK_T0:-$CHECK_HB_EPOCH} ))
if [ "$CHECK_HB_ELAPSED" -lt 0 ]; then CHECK_HB_ELAPSED=0; fi
CHECK_HB_LOG="$CHECK_DIR/state/check_heartbeat.log"
if [ "${CHECK_HB_REST##* }" = "00" ]; then
    tail -n 2000 "$CHECK_HB_LOG" > "$CHECK_HB_LOG.tmp" 2>/dev/null && mv "$CHECK_HB_LOG.tmp" "$CHECK_HB_LOG" 2>/dev/null || rm -f "$CHECK_HB_LOG.tmp" 2>/dev/null
fi
printf '%s\t%s\t%ss\n' "$CHECK_HB_TS" "$CHECK_HB_STATE" "$CHECK_HB_ELAPSED" >> "$CHECK_HB_LOG" 2>/dev/null || true
exit "$CHECK_RC"
