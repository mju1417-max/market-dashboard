#!/bin/sh
set -e
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
CHECK_T0=$(date +%s 2>/dev/null)
set +e
# 85차 트랙B: 거래소(ET) 달력 모듈 경로 — check.sh 는 research/ 를 읽기만 한다.
US_RESEARCH_DIR="$CHECK_DIR/../../research"
export US_RESEARCH_DIR CHECK_DIR
python3 - <<'PY'
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

START_MONO = time.monotonic()
KST = timezone(timedelta(hours=9))
STATE_DIR = Path(os.environ.get("US_STATE_DIR") or "state")
HIST_PATH = STATE_DIR / "market_history.json"
PATTERNS_PATH = STATE_DIR / "surge_patterns.json"
PENDING_PATH = STATE_DIR / "pending_report.json"
CURSOR_PATH = STATE_DIR / "collector_cursor.json"
DB_PATH = STATE_DIR / "us_1m.db"
UNIVERSE_PATH = STATE_DIR / "us_universe.json"

# Test/dry-run switches. The scheduler never sets these, so production behaviour
# is unchanged: US_FORCE_RUN=1 bypasses the session gate, US_TEST_MODE=1 also
# suppresses the forward-tracking book so a dry run cannot touch real ledgers.
FORCE_RUN = os.environ.get("US_FORCE_RUN") == "1"
TEST_MODE = os.environ.get("US_TEST_MODE") == "1"

# 2026-12-02 P1: 순환 몫 보장(ROT_EVERY)으로 오래된 종목의 큰 창을 받기 시작해 회차 총소요가
#   40→44~51초로 늘었다(실측 18:09·18:17·18:25). 60초 상한 여유를 확보하려고 수집 예산만 2초 줄인다.
TIME_BUDGET_SEC = 28.0   # 60초 벽시계 여유 확보(06:50 59s·07:00 초과 방지): 수집 28s + 후처리·셸 ≤ 약 50s
FETCH_CAP_DEFAULT = 250      # symbols per run while Yahoo is healthy
FETCH_CAP_CEILING = 280
FETCH_CAP_THROTTLED = 90     # after a 429 episode
HOT_MAX = 70                 # screener movers fetched first each run
EXTRA_MAX = 100              # dynamic actives layered on the base pool
REQUEST_PAUSE = 0.05
UNIVERSE_TARGET = 1400
UNIVERSE_MIN = 1200
UNIVERSE_MAX = 1500
UNIVERSE_CACHE_SEC = 20 * 3600
GAP_WINDOW_SEC = 4 * 3600    # incremental refetch window for a behind symbol
# PATCH(evo-20261124-track1 #1): 4시간보다 더 벌어진 종목은 **자르지 않고** last_ts 부터 요청한다.
#   종전: p1 = max(last_ts-120, now-4h)  → 수집이 4시간 넘게 밀리면 그 사이 봉은 영구 소실.
#   2026-11-24 00:57~04:00 크레딧 정지 뒤, 회전이 늦게 닿은 종목(품)은 04:5x 이후 요청부터
#   구간 앞부분이 잘려 나갔다(실측: 05:00 기준 277종목·1,385봉, 06:00 기준 18,005봉 소실 예상).
#   실측 대조: 같은 종목(ACGL)에 00:55~04:40 창을 직접 요청하니 225봉(구간 180봉 포함)이 0.09초에 왔다
#   → 데이터는 제공자에 남아 있고, 손실 원인은 수집기 쪽 창 절단이다.
#   보호: Yahoo 1분봉 최대 7일 → 6일로 상한, 응답은 fetch_json limit(4MB) 안(1분봉 6일 ≈ 8,640봉).
WIDE_BACKFILL_MAX_SEC = 6 * 86400
BACKFILL_RANGE = "5d"

CORE_US_SYMBOLS = [
    "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "AVGO", "TSM", "AMD",
    "NFLX", "COST", "ORCL", "CRM", "ADBE", "QCOM", "INTC", "MU", "AMAT", "LRCX",
    "KLAC", "PANW", "CRWD", "PLTR", "APP", "SNOW", "DDOG", "MDB", "NET", "ARM",
    "SMCI", "MSTR", "COIN", "HOOD", "SOFI", "RKLB", "IONQ", "RGTI", "QBTS", "OKLO",
    "SMR", "VST", "CEG", "LLY", "NVO", "UNH", "JPM", "GS", "V", "MA",
    "WMT", "HD", "DIS", "NKE", "BA", "LMT", "RTX", "CAT", "GE", "XOM",
    "CVX", "BABA", "PDD", "BIDU", "XPEV", "NIO", "LI", "RIVN", "LCID", "UBER",
    "ABNB", "SHOP", "XYZ", "PYPL", "MRVL", "ANET", "ASML", "SNPS", "CDNS", "NOW",
    # class-share tickers the Nasdaq listing dump omits but Yahoo serves
    "BRK.B", "BF.B",
]

SCREENER_URL = (
    "https://query1.finance.yahoo.com/v1/finance/screener/predefined/saved"
    "?formatted=false&count=250&scrIds={scr}&start={start}"
)
# whole-market screeners walked each run (name, pages) for the breadth track
SCREENER_PAGES = (
    ("day_gainers", 1),
    ("most_actives", 2),
    ("day_losers", 1),
    ("aggressive_small_caps", 2),
    ("small_cap_gainers", 1),
)
NASDAQ_LISTING_URL = (
    "https://api.nasdaq.com/api/screener/stocks"
    "?tableonly=true&limit=5&offset=0&download=true"
)
CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
SYMBOL_RE = re.compile(r"^[A-Z]{1,5}(\.[ABC])?$")
BAD_NAME_RE = re.compile(
    r"\bwarrants?\b|\bunits?\b|\brights?\b|\bpreferred\b|\bnotes?\b|\bfunds?\b|\betf\b|%",
    re.IGNORECASE,
)


def load_json(path, default):
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return default


def save_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def http_get(url, timeout=10, limit=None):
    req = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json, text/plain, */*",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) USStockAnalyzer/2.0",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read() if limit is None else resp.read(limit)


def fetch_json(url, timeout=7):
    return json.loads(http_get(url, timeout, 4_194_304).decode("utf-8"))


def yahoo_symbol(sym):
    return sym.replace(".", "-")


def to_num(value):
    try:
        return float(str(value).replace("$", "").replace(",", "").replace("%", ""))
    except (TypeError, ValueError):
        return 0.0


def window_start(last_ts, now_utc_ts, gap_sec=GAP_WINDOW_SEC, max_sec=WIDE_BACKFILL_MAX_SEC):
    """증분 재수집의 시작 시각 — **벌어진 만큼** 되돌아간다(2026-11-24 P0 수리).

    · 평소(now-last <= gap): max(last-120, now-gap)  ← 응답을 작게 유지(종전과 동일).
    · 4시간 넘게 밀렸다: last-120 부터. 4시간 창으로 자르면 그 앞부분이 **영구 소실**된다
      (정지·크레딧 소진·429 스로틀 뒤 회전이 늦게 닿는 종목이 정확히 이 경우).
    · 하한: Yahoo 1분봉 한도(7일)보다 여유 있는 max_sec 전까지만.
    """
    last_ts = int(last_ts)
    if (now_utc_ts - last_ts) <= gap_sec:
        return max(last_ts - 120, now_utc_ts - gap_sec)
    return max(last_ts - 120, now_utc_ts - max_sec)


def parse_chart(sym, ydata, now_utc_ts):
    """Yahoo chart JSON -> (candle rows, meta). Raises on an error payload."""
    chart = ydata.get("chart") or {}
    results = chart.get("result") or []
    err = chart.get("error") or {}
    if not results:
        raise RuntimeError((err.get("description") or "empty chart result")[:180])
    res = results[0] or {}
    meta = res.get("meta", {}) if isinstance(res, dict) else {}
    ts_list = res.get("timestamp") or []
    quote = (res.get("indicators", {}).get("quote") or [{}])[0]
    opens = quote.get("open") or []
    highs = quote.get("high") or []
    lows = quote.get("low") or []
    closes = quote.get("close") or []
    vols = quote.get("volume") or []
    rows = []
    for t, o, h, l, c, v in zip(ts_list, opens, highs, lows, closes, vols):
        if t is None or t >= now_utc_ts or None in (o, h, l, c):
            continue
        ts_kst = datetime.fromtimestamp(t, tz=KST).strftime("%Y-%m-%dT%H:%M:%S")
        rows.append((sym, int(t), ts_kst, float(o), float(h), float(l), float(c), float(v or 0)))
    return rows, meta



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
        _skip = ROUTE_STATS.get("old_keys") or set()
        for r in rows:
            try:
                t = int(ts_parser(r[ts_idx])) if ts_parser else int(r[ts_idx])
            except Exception:
                continue
            if _skip and (r[key_idx], t - t % 60) in _skip:
                continue                      # 아카이브로 간 봉 — 영수증도 부품에만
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


def build_universe():
    """Daily US common-stock pool: top market cap plus top dollar volume.

    Sources: the Nasdaq screener listing dump (price, market cap, volume in one
    JSON pull) joined with the Nasdaq Trader symbol directories for the ETF and
    test-issue flags. A few requests per day, so the pool costs almost nothing.
    """
    rows = fetch_json(NASDAQ_LISTING_URL, timeout=25)["data"]["rows"]
    listing = {}
    for r in rows:
        sym = (r.get("symbol") or "").strip()
        if not sym:
            continue
        listing[sym] = (
            to_num(r.get("lastsale")),
            to_num(r.get("marketCap")),
            to_num(r.get("volume")),
            r.get("name") or "",
        )

    flags = {}
    for feed in ("nasdaqlisted", "otherlisted"):
        try:
            text = http_get(
                "https://www.nasdaqtrader.com/dynamic/SymDir/%s.txt" % feed, 20
            ).decode("utf-8", "replace")
        except Exception:
            continue
        lines = [l for l in text.splitlines() if "|" in l and "File Creation Time" not in l]
        if not lines:
            continue
        header = lines[0].split("|")
        sym_key = "Symbol" if "Symbol" in header else "ACT Symbol"
        for line in lines[1:]:
            parts = line.split("|")
            if len(parts) < len(header):
                continue
            rec = dict(zip(header, parts))
            sym = (rec.get(sym_key) or "").strip()
            if sym:
                flags[sym] = (rec.get("ETF", "N"), rec.get("Test Issue", "N"))

    cands = []
    for sym, (price, mcap, vol, name) in listing.items():
        if not SYMBOL_RE.match(sym):
            continue
        if BAD_NAME_RE.search(name):
            continue
        flag = flags.get(sym)
        if flag and (flag[0] == "Y" or flag[1] == "Y"):
            continue
        if price < 1.0 or vol <= 0 or mcap <= 0:
            continue
        cands.append((sym, price, mcap, vol))

    if len(cands) < UNIVERSE_MIN:
        raise RuntimeError("universe candidates too small: %d" % len(cands))

    keep_cap = UNIVERSE_TARGET - 300
    cands.sort(key=lambda c: -c[2])
    top_cap = cands[:keep_cap]
    rest = sorted(cands[keep_cap:], key=lambda c: -(c[1] * c[3]))
    chosen = top_cap + rest[: UNIVERSE_TARGET - len(top_cap)]

    symbols = []
    seen = set()
    for sym in CORE_US_SYMBOLS + [c[0] for c in chosen]:
        if sym not in seen and SYMBOL_RE.match(sym):
            seen.add(sym)
            symbols.append(sym)
    symbols = symbols[:UNIVERSE_TARGET]

    dv_floor = (rest[len(rest) - 1][1] * rest[len(rest) - 1][3]) if rest else None
    return {
        "symbols": symbols,
        "count": len(symbols),
        "source": "nasdaq_listing+symdir",
        "candidates": len(cands),
        "market_cap_floor_usd": top_cap[-1][2] if top_cap else None,
        "dollar_volume_floor_usd": dv_floor,
        "stale": False,
        "built_at": datetime.now(KST).isoformat(),
    }


def ensure_universe(now):
    prev = load_json(UNIVERSE_PATH, {})
    prev_syms = [s for s in (prev.get("symbols") or []) if SYMBOL_RE.match(s)]
    built_at = None
    if prev.get("built_at"):
        try:
            built_at = datetime.fromisoformat(prev["built_at"])
        except ValueError:
            built_at = None
    if built_at is not None and (now - built_at).total_seconds() < UNIVERSE_CACHE_SEC and len(prev_syms) >= UNIVERSE_MIN:
        prev["symbols"] = prev_syms
        prev["stale"] = False
        return prev
    try:
        fresh = build_universe()
        save_json(UNIVERSE_PATH, fresh)
        return fresh
    except Exception as ue:
        if len(prev_syms) >= UNIVERSE_MIN:
            prev["symbols"] = prev_syms
            prev["stale"] = True
            prev["rebuild_error"] = str(ue)[:200]
            return prev
        return {
            "symbols": list(CORE_US_SYMBOLS),
            "count": len(CORE_US_SYMBOLS),
            "source": "core_fallback",
            "stale": True,
            "rebuild_error": str(ue)[:200],
            "built_at": prev.get("built_at"),
        }

def us_session_gate(now_kst):
    """85차 트랙B — 거래소(ET) 달력으로 세션 판정. (in_session, info, source) 반환.

    research/us_market_calendar.py 가 단일 기준이다. 읽지 못하면 옛 KST 요일 게이트로
    폴백하고 source="legacy" 로 남긴다(게이트가 죽어 수집이 멈추는 일은 없게).
    """
    try:
        import sys as _sys
        _cands = [os.environ.get("US_RESEARCH_DIR")]
        if os.environ.get("CHECK_DIR"):
            _cands.append(os.path.join(os.environ["CHECK_DIR"], "..", "..", "research"))
        _cands.append("<WORKSPACE>/research")
        _rd = None
        for _c in _cands:
            if _c and os.path.isdir(_c):
                _rd = os.path.abspath(_c)
                break
        if _rd and _rd not in _sys.path:
            _sys.path.insert(0, _rd)
        import us_market_calendar as _cal
        ok, info = _cal.gate(now_kst)
        return bool(ok), info, "calendar"
    except Exception as _exc:
        wd = now_kst.weekday()  # 0=Mon .. 6=Sun
        hm = (now_kst.hour, now_kst.minute)
        ok = (
            (wd == 0 and hm >= (18, 0))
            or (1 <= wd <= 4 and (hm <= (10, 15) or hm >= (18, 0)))
            or (wd == 5 and hm <= (10, 15))
        )
        return bool(ok), {"kind": "legacy", "reason": "달력 모듈 읽기 실패 → 요일 폴백",
                          "error": "%s: %s" % (type(_exc).__name__, str(_exc)[:160]),
                          "in_session": bool(ok)}, "legacy"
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
    _alive, _arch_n = route_aligned(aligned)
    if _alive:
        conn.executemany(_INS_BAR, _alive)
    new_rows += _arch_n                     # 부품으로 간 신규 행도 '새로 받은 봉'이다
    ROUTE_STATS["live"] += len(_alive)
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


# ── 제88차 마무리 2항: 보관 창보다 오래된 백필 → 아카이브 직행 라우팅 ──────────────
#   US 는 라이브(최근 3 ET 세션+커서)와 아카이브 부품으로 나뉘어 있다. range=5d 백필에는
#   보관 창 이전 봉이 섞여 들어오는데, 그것을 라이브에 넣으면 라이브가 다시 커지고
#   부품과 같은 키가 양쪽에 생긴다. 창 밖 봉은 최신 부품에 INSERT OR IGNORE 로 보낸다.
#   규칙 출처: research/us_bar_routing.py (사본 시험 통과). 모듈이 없으면 종전 경로 그대로.
ROUTE_STATS = {"on": False, "live": 0, "archive": 0, "fallback": 0, "cut": None,
               "part": None, "error": None, "old_keys": set()}
_ROUTE_STATE_DIR = str(Path(STATE_DIR).resolve())
try:
    _rd = None
    for _c in (os.environ.get("CHECK_DIR"), os.environ.get("US_RESEARCH_DIR")):
        if _c:
            _q = Path(_c).resolve()
            _cand = _q.parent.parent / "research" if _q.name != "research" else _q
            if (_cand / "us_bar_routing.py").exists():
                _rd = _cand
                break
    if _rd is None:
        _rd = Path("<WORKSPACE>/research")
    if str(_rd) not in sys.path:
        sys.path.insert(0, str(_rd))
    import us_bar_routing as _UBR
    ROUTE_STATS["on"] = True
except Exception as _uexc:                      # 라우터가 없으면 라이브 단일 경로(종전 동작)
    _UBR = None
    ROUTE_STATS["error"] = "%s: %s" % (type(_uexc).__name__, str(_uexc)[:120])


def route_aligned(aligned):
    """(라이브로 넣을 행, 부품으로 보낸 수) — 실패하면 전체를 라이브로 돌려준다."""
    if not aligned or _UBR is None:
        return list(aligned or []), 0
    try:
        live, old, rc = _UBR.split_rows(_ROUTE_STATE_DIR, aligned)
        if not old:
            return live, 0
        res = _UBR.route_rows(old, _ROUTE_STATE_DIR)
        ROUTE_STATS["cut"] = (rc or {}).get("cut_utc")
        ROUTE_STATS["part"] = res.get("archive_path")
        if res.get("fallback"):
            ROUTE_STATS["fallback"] += 1
            return live + old, 0
        ROUTE_STATS["archive"] += int(res.get("archive") or 0)
        for r in old:                          # 이 회차 영수증도 부품으로 갔으므로 라이브 영수증에서 뺀다
            ROUTE_STATS["old_keys"].add((r[0], int(r[1]) - int(r[1]) % 60))
        return live, int(res.get("archive") or 0)
    except Exception as _exc:
        ROUTE_STATS["fallback"] += 1
        ROUTE_STATS["error"] = "%s: %s" % (type(_exc).__name__, str(_exc)[:120])
        return list(aligned), 0


try:
    if PENDING_PATH.exists():
        pending = load_json(PENDING_PATH, None)
        if isinstance(pending, dict) and pending:
            print(json.dumps(pending, ensure_ascii=False))
            sys.exit(0)

    now = datetime.now(KST)
    # 85차 트랙B: 요일·KST 시각 게이트 → **거래소 현지(ET) 달력** 판정.
    #   종전에는 11-26(ET 휴장) 16시간 15분, 11-27(ET 13:00 조기폐장) 3시간을 장중으로 오판했다.
    #   달력 모듈을 못 읽으면 옛 요일 게이트로 폴백한다(수집이 멈추지 않게).
    in_session, session_info, gate_src = us_session_gate(now)
    try:
        (STATE_DIR / "session_gate.json").write_text(
            json.dumps(dict(session_info, source=gate_src, checked_at=now.isoformat()), ensure_ascii=False),
            encoding="utf-8")
    except Exception:
        pass
    if not in_session and not FORCE_RUN:
        sys.exit(1)

    today_str = now.strftime("%Y-%m-%d")
    now_utc_ts = int(datetime.now(timezone.utc).replace(second=0, microsecond=0).timestamp())

    hist = load_json(HIST_PATH, {"prev_snapshot": {}, "last_report_slot": None, "last_reported_surges": 0})
    patterns = load_json(PATTERNS_PATH, {"surges": []})
    cursor = load_json(CURSOR_PATH, {})

    STATE_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30.0)
    conn.execute("PRAGMA busy_timeout=15000")
    init_db(conn)

    # ---- 1. daily universe pool (1,200~1,500 US common stocks) ----------
    universe = ensure_universe(now)
    base_symbols = list(universe["symbols"])
    base_set = set(base_symbols)
    throttle_until = float(cursor.get("throttle_until") or 0)

    # ---- 2. whole-market screeners: breadth track + hot movers ----------
    screener_quotes = {}
    moves = {}
    for scr, pages in SCREENER_PAGES:
        for page in range(pages):
            if (time.monotonic() - START_MONO) > TIME_BUDGET_SEC * 0.28:
                break
            try:
                sdata = fetch_json(SCREENER_URL.format(scr=scr, start=page * 250))
                quotes = sdata.get("finance", {}).get("result", [{}])[0].get("quotes", [])
            except Exception:
                quotes = []
            if not quotes:
                break
            for q in quotes:
                sym = q.get("symbol")
                if not sym or not SYMBOL_RE.match(sym):
                    continue
                px = q.get("postMarketPrice") or q.get("preMarketPrice") or q.get("regularMarketPrice")
                if not px or px <= 0:
                    continue
                screener_quotes[sym] = float(px)
                chg = abs(to_num(q.get("regularMarketChangePercent")))
                vol = to_num(q.get("regularMarketVolume"))
                score = chg * 1000.0 + vol / 1e6
                if score > moves.get(sym, (-1.0, 0.0))[0]:
                    moves[sym] = (score, chg)
            if len(quotes) < 250:
                break

    extra_symbols = [s for s in screener_quotes if s not in base_set and screener_quotes[s] >= 1.0]
    extra_symbols.sort(key=lambda s: -moves.get(s, (0.0, 0.0))[0])
    extra_symbols = extra_symbols[:EXTRA_MAX]
    # watched pool = daily base pool + the day's dynamic actives, capped at UNIVERSE_MAX
    pool_symbols = base_symbols + extra_symbols
    if len(pool_symbols) > UNIVERSE_MAX:
        pool_symbols = pool_symbols[:UNIVERSE_MAX]
    pool_set = set(pool_symbols)
    pool_size = len(pool_symbols)

    dead = [s for s in (cursor.get("dead_symbols") or []) if isinstance(s, str)]
    if cursor.get("dead_date") != today_str:
        dead = []
    dead_set = set(dead)

    # ---- 3. fetch queue: hot movers first, then round-robin rotation ----
    queue = []
    seen_q = set()

    def push(sym, tag):
        if not sym or sym in seen_q or sym in dead_set:
            return
        if not SYMBOL_RE.match(sym):
            return
        seen_q.add(sym)
        queue.append((sym, tag))

    for fn in ("forward_trades.json", "forward_trades_gen16.json"):
        ft_data = load_json(STATE_DIR / fn, {})
        for bucket in ("pending", "open"):
            for item in ft_data.get(bucket, []) or []:
                push(item.get("symbol"), "hot")

    for sym in sorted(moves, key=lambda s: -moves[s][0])[:HOT_MAX]:
        push(sym, "hot")
    for s in patterns["surges"][-40:]:
        sym = s.get("symbol")
        if sym and sym in screener_quotes:
            push(sym, "hot")

    # ---- 3-0. (40차 P0-2) 연구 60종목 우선 큐 ------------------------------------
    #   자가발전 액션이 쓰는 US 연구 유니버스(컷오프 고정 60종목)를 매 회차 **먼저** 수집한다.
    #   · 전체 풀 순환 수집은 그대로 유지된다(연구 종목은 순환 큐에서 중복 제거될 뿐, 풀은 줄지 않는다).
    #   · 420초 stale 게이트는 완화하지 않는다 — 이 큐의 목적이 그 게이트 안에 들어오게 하는 것이다.
    research_syms = []
    research_src = "unavailable"
    try:
        _root = Path(STATE_DIR).resolve().parent
        _src = Path(os.environ.get("US_RESEARCH_UNIVERSE") or
                    (_root.parent / "\U0001f52c-\uc790\uac00\ubc1c\uc804-\ud328\ud134-\uc5f0\uad6c" / "state" / "prod_universe_US.json"))
        _d = json.loads(_src.read_text(encoding="utf-8"))
        research_syms = [s for s in (_d.get("US") or _d.get("symbols") or []) if s]
        research_src = "selfdev_prod_universe"
        try:
            (STATE_DIR / "us_research_universe.json").write_text(
                json.dumps({"US": research_syms}, ensure_ascii=False), encoding="utf-8")
        except OSError:
            pass
    except Exception:
        try:
            _d = json.loads((STATE_DIR / "us_research_universe.json").read_text(encoding="utf-8"))
            research_syms = [s for s in (_d.get("US") or _d.get("symbols") or []) if s]
            research_src = "state_copy"
        except Exception:
            research_syms = []
            research_src = "unavailable"
    for _sym in research_syms:
        push(_sym, "res")

    start_sym = cursor.get("next_symbol")
    rot_start = pool_symbols.index(start_sym) if start_sym in pool_set else 0
    for sym in pool_symbols[rot_start:] + pool_symbols[:rot_start]:
        push(sym, "rot")

    # 2026-12-02 P1: **순환 몫 보장**. 큐가 hot(추적·급등)→res(연구 60)→rot 순서라 예산(38초)이
    #   hot/research 에서 먼저 소진되면 rot 은 회차당 1종목이었다(실측 2026-12-02 10:13:
    #   processed 155 = hot 101 + res 53 + rot 1 → 1,400종목 풀 순환에 7일). 그래서 hot/research
    #   12건마다 순환 1건을 끼워 **회차당 최소 10종목**은 순환하게 한다(hot 은 여전히 우선이고,
    #   큐에서 빠지는 종목은 없다 — 순서만 바뀐다).
    ROT_RESERVE = 12
    ROT_EVERY = 10
    rot_queue = [(s, t) for s, t in queue if t == "rot"]
    head_queue = [(s, t) for s, t in queue if t != "rot"]
    if rot_queue:
        first, rest_rot = rot_queue[:ROT_RESERVE], rot_queue[ROT_RESERVE:]
        spliced, ri = [], 0
        for i, item in enumerate(head_queue):
            spliced.append(item)
            if ri < len(first) and (i + 1) % ROT_EVERY == 0:
                spliced.append(first[ri])
                ri += 1
        spliced.extend(first[ri:])
        spliced.extend(rest_rot)
        queue = spliced

    processed = 0
    bars_new = 0            # 85차: 실제 새 행(정규화 후)
    bars_confirmed = 0      # 85차: 임시봉을 확정봉으로 교체한 건수
    tag_counts = {}
    errors = 0
    throttled = 0
    throttle_streak = 0
    delta_bars = 0
    cycles = int(cursor.get("total_cycles") or 0)
    next_symbol = start_sym if start_sym in pool_set else pool_symbols[0]
    next_idx = rot_start
    per_req = []
    cap = FETCH_CAP_DEFAULT
    last_avg = float(cursor.get("last_avg_req_sec") or 0)
    if last_avg and last_avg < 0.11:
        cap = min(FETCH_CAP_CEILING, FETCH_CAP_DEFAULT + 30)
    if throttle_until > time.time():
        cap = FETCH_CAP_THROTTLED
    elif cursor.get("last_batch_throttled"):
        cap = 140

    prev_snap = hist.get("prev_snapshot", {})
    new_snap = dict(prev_snap)

    def is_dup_surge(sym, px):
        for s in patterns["surges"][-120:]:
            if s.get("symbol") == sym and abs(float(s.get("cur_price", 0)) - float(px)) < 1e-6:
                return True
        return False

    def record_surge(sym, cur_price, prev_price, basis, gap_sec=None):
        jump = (cur_price / prev_price - 1.0) * 100.0
        if jump < 5.0 or is_dup_surge(sym, cur_price):
            return False
        entry = {
            "symbol": sym,
            "detected_at": now.isoformat(),
            "jump_pct_since_prev": round(jump, 2),
            "prev_price": prev_price,
            "cur_price": cur_price,
            "basis": basis,
        }
        if gap_sec is not None:
            entry["gap_sec"] = int(gap_sec)
        patterns["surges"].append(entry)
        return True

    def snapshot_gap_sec(sym):
        stamp = (prev_snap.get(sym) or {}).get("updated_at")
        if not stamp:
            return None
        try:
            return (now - datetime.fromisoformat(stamp)).total_seconds()
        except ValueError:
            return None

    # Track 1: screener-wide surge (+5% since previous run, $1 floor)
    for sym, px in screener_quotes.items():
        if px >= 1.0 and sym in prev_snap and float(prev_snap[sym].get("price") or 0) >= 1.0:
            record_surge(sym, px, float(prev_snap[sym]["price"]), "snapshot", snapshot_gap_sec(sym))
        new_snap[sym] = {"price": px, "updated_at": now.isoformat()}

    # Track 2: rotation fetch of 1m candles for the pool
    for sym, tag in queue:
        if processed >= cap:
            break
        if (time.monotonic() - START_MONO) >= TIME_BUDGET_SEC:
            break
        ysym = yahoo_symbol(sym)
        last_ts = conn.execute(
            "SELECT MAX(ts_utc) FROM candles_1m WHERE symbol=?", (sym,)
        ).fetchone()[0]
        if last_ts is None:
            url = CHART_URL.format(sym=ysym) + "?range=%s&interval=1m&includePrePost=true" % BACKFILL_RANGE
        else:
            p1 = window_start(int(last_ts), now_utc_ts)
            url = CHART_URL.format(sym=ysym) + (
                "?interval=1m&includePrePost=true&period1=%d&period2=%d" % (p1, now_utc_ts)
            )
        t_req = time.monotonic()
        try:
            ydata = fetch_json(url, timeout=7)
            rows, meta = parse_chart(sym, ydata, now_utc_ts)
            # Self-healing: if a windowed request came back empty while the symbol is
            # behind, retry once with a plain 1d range so a window quirk cannot leave
            # a hole in the series.
            if not rows and in_session and last_ts is not None and (now_utc_ts - int(last_ts)) > 600:
                retry = fetch_json(CHART_URL.format(sym=ysym) + "?range=1d&interval=1m&includePrePost=true", timeout=7)
                rows2, meta2 = parse_chart(sym, retry, now_utc_ts)
                if rows2:
                    rows, meta = rows2, meta2

            # 85차 트랙B: 부분봉(초≠0)을 분 키로 정규화한다 — 같은 분은 확정봉이 이긴다.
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

            if cur_price and float(cur_price) >= 1.0:
                if sym not in screener_quotes and sym in prev_snap and float(prev_snap[sym].get("price") or 0) >= 1.0:
                    record_surge(sym, float(cur_price), float(prev_snap[sym]["price"]), "snapshot", snapshot_gap_sec(sym))
                # 5-minute candle jump only when the two bars really are ~5 minutes apart
                if len(rows) >= 6:
                    span = rows[-1][1] - rows[-6][1]
                    back = float(rows[-6][6])
                    if 240 <= span <= 600 and back >= 1.0 and float(rows[-1][6]) >= 1.0:
                        record_surge(sym, float(rows[-1][6]), back, "candles_5m", span)
                if sym not in screener_quotes:
                    new_snap[sym] = {"price": float(cur_price), "updated_at": now.isoformat()}

            cnt = conn.execute("SELECT COUNT(*) FROM candles_1m WHERE symbol=?", (sym,)).fetchone()[0]
            conn.execute(
                """INSERT INTO fetch_log (symbol, last_fetched_at, status, error_msg, candles_saved)
                   VALUES (?, ?, 'ok', NULL, ?)
                   ON CONFLICT(symbol) DO UPDATE SET
                     last_fetched_at=excluded.last_fetched_at,
                     status='ok', error_msg=NULL, candles_saved=excluded.candles_saved""",
                (sym, now.isoformat(), cnt),
            )
            conn.commit()
            throttle_streak = 0
        except urllib.error.HTTPError as he:
            code = getattr(he, "code", 0)
            if code == 429:
                throttled += 1
                throttle_streak += 1
                time.sleep(1.0)
            else:
                errors += 1
                throttle_streak = 0
                if code in (400, 401, 404) and sym not in dead_set:
                    dead_set.add(sym)
                    dead.append(sym)
                conn.execute(
                    """INSERT INTO fetch_log (symbol, last_fetched_at, status, error_msg)
                       VALUES (?, ?, 'error', ?)
                       ON CONFLICT(symbol) DO UPDATE SET
                         last_fetched_at=excluded.last_fetched_at,
                         status='error', error_msg=excluded.error_msg""",
                    (sym, now.isoformat(), ("HTTP %s" % code)[:200]),
                )
                conn.commit()
        except Exception as ce:
            errors += 1
            throttle_streak = 0
            conn.execute(
                """INSERT INTO fetch_log (symbol, last_fetched_at, status, error_msg)
                   VALUES (?, ?, 'error', ?)
                   ON CONFLICT(symbol) DO UPDATE SET
                     last_fetched_at=excluded.last_fetched_at,
                     status='error', error_msg=excluded.error_msg""",
                (sym, now.isoformat(), str(ce)[:200]),
            )
            conn.commit()
        finally:
            per_req.append(time.monotonic() - t_req)

        processed += 1
        tag_counts[tag] = tag_counts.get(tag, 0) + 1
        if tag == "rot":
            pos = pool_symbols.index(sym) if sym in pool_set else rot_start
            nxt = (pos + 1) % len(pool_symbols)
            if nxt == 0:
                cycles += 1
            next_symbol = pool_symbols[nxt]
            next_idx = nxt
        if throttle_streak >= 3:
            break
        time.sleep(REQUEST_PAUSE)

    elapsed = time.monotonic() - START_MONO
    if throttle_streak >= 3 or throttled >= 3:
        throttle_until = time.time() + 300
    elif throttle_until and throttle_until < time.time():
        throttle_until = 0.0

    # prune stale price snapshots so market_history.json does not grow forever
    cutoff = (now - timedelta(hours=48)).isoformat()
    new_snap = {s: v for s, v in new_snap.items() if (v.get("updated_at") or "") >= cutoff}

    # 88차 마무리 2항: 이번 회차 라우팅 결과를 남긴다(창 밖 백필→아카이브). 실패해도 수집은 계속.
    try:
        _rs = {k: v for k, v in ROUTE_STATS.items() if k != "old_keys"}
        _rs.update({"at": now.isoformat(timespec="seconds"),
                    "cut_utc_iso": (datetime.fromtimestamp(_rs["cut"], timezone.utc).isoformat()
                                    if _rs.get("cut") else None),
                    "rules": "ts_utc >= 보관 창 → 라이브 / < 창 → 최신 아카이브 부품 (양쪽 INSERT OR IGNORE)",
                    "source": "research/us_bar_routing.py"})
        save_json(STATE_DIR / "us_bar_route.json", _rs)
    except Exception as _re:
        print("route stats write failed: %s" % _re, file=sys.stderr)

    db_tot, db_syms = conn.execute("SELECT COALESCE(SUM(candles_saved), 0), COUNT(CASE WHEN candles_saved > 0 THEN 1 END) FROM fetch_log").fetchone()
    err_cnt = conn.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0]
    conn.close()

    save_json(PATTERNS_PATH, {"surges": patterns["surges"][-300:]})
    save_json(CURSOR_PATH, {
        "next_symbol": next_symbol,
        "next_idx": next_idx,
        "total_cycles": cycles,
        "universe_size": pool_size,
        "universe_base": len(base_symbols),
        "universe_dynamic": pool_size - len(base_symbols),
        "universe_source": universe.get("source"),
        "last_batch_processed": processed,
        "last_batch_errors": errors,
        "last_batch_throttled": throttled,
        "last_avg_req_sec": round(sum(per_req) / len(per_req), 3) if per_req else cursor.get("last_avg_req_sec"),
        "throttle_until": throttle_until,
        "fetch_cap": cap,
        "dead_symbols": dead[-300:],
        "dead_date": today_str,
        "last_run_at": now.isoformat(),
    })

    # (40차 P0-2) 큐 통계 — 우선 큐 도입 전후를 같은 지표로 비교하기 위한 실측 기록.
    try:
        _ru = globals().get("research_syms") or []
        _ru_set = set(_ru)
        _cx = sqlite3.connect("file:%s?mode=ro" % DB_PATH, uri=True, timeout=5)
        _fl = dict(_cx.execute("SELECT symbol, last_fetched_at FROM fetch_log").fetchall())
        _cx.close()

        def _ages(syms):
            out = []
            for s in syms:
                v = _fl.get(s)
                if not v:
                    continue
                try:
                    out.append((now - datetime.fromisoformat(v)).total_seconds())
                except Exception:
                    pass
            return sorted(out)

        def _pct(v, p):
            return (round(v[min(len(v) - 1, int(len(v) * p))], 1) if v else None)

        _ra = _ages(_ru)
        _oa = _ages([s for s in pool_symbols if s not in _ru_set])
        _stats = dict(at=now.isoformat(), processed=processed, cap=cap, tag_counts=tag_counts,
                      elapsed_s=round(elapsed, 2), errors=errors, throttled=throttled,
                      avg_req_sec=(round(sum(per_req) / len(per_req), 4) if per_req else None),
                      next_symbol=next_symbol, total_cycles=cycles,
                      research_n=len(_ru), research_fetched=sum(1 for s in _ru if s in _fl),
                      research_source=globals().get("research_src"),
                      lag_research_median_s=_pct(_ra, 0.5), lag_research_p90_s=_pct(_ra, 0.9),
                      lag_other_median_s=_pct(_oa, 0.5), lag_other_p90_s=_pct(_oa, 0.9),
                      lag_research_n=len(_ra), lag_other_n=len(_oa))
        (STATE_DIR / "queue_stats.json").write_text(json.dumps(_stats, ensure_ascii=False))
    except Exception:
        pass

    # 85차 트랙B: 이번 회차 정규화 기록(있을 때만) — 원천 시각 보존 증거.
    if PARTIAL_LOG:
        try:
            with open(STATE_DIR / "partial_bar_norm.jsonl", "a", encoding="utf-8") as _pf:
                for _e in PARTIAL_LOG:
                    _pf.write(json.dumps(dict(_e, at=now.isoformat()), ensure_ascii=False) + "\n")
        except Exception:
            pass

    slot_key = "%s-%02d-%d" % (today_str, now.hour, now.minute // 30)
    last_slot = hist.get("last_report_slot")
    last_reported_at = hist.get("last_reported_at")
    if last_reported_at is None:
        # first run after this upgrade: treat the samples already on disk as reported
        last_reported_at = (patterns["surges"][-1].get("detected_at") or "") if patterns["surges"] else ""
    new_entries = [e for e in patterns["surges"] if (e.get("detected_at") or "") > last_reported_at]
    # a real intraday surge = candle-verified 5m move or a snapshot within ~20 minutes;
    # longer gaps are session-open gaps and must not pull the AI awake on their own
    fast_entries = [
        e for e in new_entries
        if e.get("basis") == "candles_5m" or (e.get("gap_sec") is not None and e.get("gap_sec") <= 1200)
    ]
    new_surges = len(fast_entries)
    new_gap_samples = len(new_entries) - new_surges
    report_due = (last_slot != slot_key) or (new_surges >= 6)
    new_surge_detail = [
        {
            "symbol": s.get("symbol"),
            "jump_pct": s.get("jump_pct_since_prev"),
            "basis": s.get("basis", "snapshot"),
            "gap_sec": s.get("gap_sec"),
            "price": s.get("cur_price"),
            "at": (s.get("detected_at") or ""),   # [FIX 2026-12-05] HH:MM 절단 → ISO(초까지)
        }
        for s in new_entries[-12:]
    ]

    if report_due and not TEST_MODE:
        hist["last_report_slot"] = slot_key
        hist["last_reported_at"] = now.isoformat()
        hist["last_reported_surges"] = min(len(patterns["surges"]), 300)

    hist["prev_snapshot"] = new_snap
    save_json(HIST_PATH, hist)

    if report_due and not TEST_MODE:
        report = {
            "timestamp": now.strftime("%Y-%m-%d %H:%M KST"),
            "universe_size": pool_size,
            "universe_base": len(base_symbols),
            "universe_dynamic_actives": pool_size - len(base_symbols),
            "universe_source": universe.get("source"),
            "new_surges_since_last_report": max(0, new_surges),
            "new_session_gap_samples": max(0, new_gap_samples),
            "new_surges_detail": new_surge_detail,
            "total_surge_samples": len(patterns["surges"]),
            "db_1m_summary": {
                "total_candles": db_tot,
                "symbols_with_data": db_syms,
                "completed_full_cycles": cycles,
                "fetch_errors": err_cnt,
            },
        }
        save_json(PENDING_PATH, report)
        print(json.dumps(report, ensure_ascii=False))
        sys.exit(0)

    if FORCE_RUN:
        print(json.dumps({
            "dry_run": True,
            "at": now.isoformat(),
            "in_session": in_session,
            "universe_size": pool_size,
            "universe_base": len(base_symbols),
            "universe_dynamic": pool_size - len(base_symbols),
            "universe_source": universe.get("source"),
            "universe_stale": universe.get("stale"),
            "queue_len": len(queue),
            "processed": processed,
            "errors": errors,
            "throttled": throttled,
            "delta_bars": delta_bars,
            "bars_new": bars_new,
            "bars_confirmed_from_partial": bars_confirmed,
            "partial_norm_events": len(PARTIAL_LOG),
            "fetch_cap": cap,
            "next_symbol": next_symbol,
            "elapsed_sec": round(elapsed, 2),
            "avg_req_sec": round(sum(per_req) / len(per_req), 3) if per_req else None,
            "dead_symbols": len(dead),
            "db_candles": db_tot,
            "db_symbols": db_syms,
            "report_due": report_due,
            "test_mode": TEST_MODE,
        }, ensure_ascii=False))
        sys.exit(0)

    sys.exit(1)

except Exception as error:
    print("US stock check failed: %s" % error, file=sys.stderr)
    sys.exit(2)
PY

# Forward paper-trading tracks (2026-11-19 3순위 개편): US_S3(3승 6패 -7.70%)는 폐기했고
# (장부는 state/archive/forward_trades_us_s3_archived_20261119.json), 대신
# US_WAVE_RANK(ACCEL×동결 파형 템플록, 일 5건 Shadow)를 돌린다. 둘 다 us_1m.db를
# 읽기만 하고 자기 장부만 쓴다. 예산이 모자라면 건너뛰고, 종료코드는 절대 바꾸지 않는다.
CHECK_RC=$?
CHECK_TG_STATE=""
CHECK_ELAPSED=0
if [ -n "$CHECK_T0" ]; then
    CHECK_ELAPSED=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))
fi
STATE_SUBDIR="${US_STATE_DIR:-state}"
case "$STATE_SUBDIR" in
    /*) TRACK_STATE_DIR="$STATE_SUBDIR" ;;
    *) TRACK_STATE_DIR="$CHECK_DIR/$STATE_SUBDIR" ;;
esac
if [ "$CHECK_RC" -ne 2 ] && [ "$CHECK_ELAPSED" -lt 53 ] && [ "${US_TEST_MODE:-0}" != "1" ]; then
    python3 "$CHECK_DIR/../../research/forward_tracker.py" --track US_WAVE_RANK \
        --state-dir "$TRACK_STATE_DIR" --check-elapsed "$CHECK_ELAPSED" \
        --max-runtime 4 >/dev/null 2>&1
fi

# Generation-16 forward track (surge_miner 우승 규칙): same read-only DB, its own
# ledger state/forward_trades_gen16.json (never touches forward_trades.json).
# Only runs when what is left of the 60s check budget can absorb it, and it can
# never change the check's exit code.
if [ -n "$CHECK_T0" ]; then
    CHECK_ELAPSED=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))
fi
if [ "$CHECK_RC" -ne 2 ] && [ "$CHECK_ELAPSED" -lt 56 ] && [ "${US_TEST_MODE:-0}" != "1" ]; then
    python3 "$CHECK_DIR/../../research/forward_tracker.py" --track US_GEN16 \
        --state-dir "$TRACK_STATE_DIR" --check-elapsed "$CHECK_ELAPSED" \
        --max-runtime 3 >/dev/null 2>&1
fi

# ── 미국 선물·VIX·프리마켓 시세 **지연 실측 기록** (2026-11-28 제100차 3항) ────────
#   왜: 미국 선물(ES·NQ)·VIX·프리마켓은 업비트/한국장보다 먼저 움직이는 장세 선행 신호인데,
#   지금은 어느 파이프라인도 그 값을 남기지 않는다. 파일럿(p103)에서 Yahoo chart v8 이
#   무료·무키로 200 응답(실측 0.07~0.17초)하는 유일한 경로임을 확인했다.
#   · 기록만 한다 — 매매·알림·승격에 쓰지 않는다(live_enabled=false 유지).
#   · 값·타임스탬프·지연(lag_sec = 지금 − 마지막 1분봉)·응답시간을 state/us_lead_signals.{json,jsonl} 에 남긴다.
#   · 24시간 거래되는 BTC-USD 를 대조군으로 함께 재서, 휴장일에 파이프라인 자체의 지연을 분리한다.
#   · 격리: 전체 마감 8초(--deadline-s)·요청 타임아웃 6초 + 셈 timeout 10. 실패는 로그 한 줄만 남기고
#     종료코드를 바꾸지 않는다(마지막 `|| true`). 테스트 모드에서도 돌지 않는다.
if [ "$CHECK_RC" -ne 2 ] && [ "${CHECK_ELAPSED:-99}" -lt 46 ] && [ "${US_TEST_MODE:-0}" != "1" ]; then
    UL_OUT=$(timeout 10 python3 "$CHECK_DIR/../../research/us_lead_signals.py" \
        --state-dir "$CHECK_DIR/state" --timeout 5 --deadline-s 8 2>/dev/null) || true
    printf '%s\t%s\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)" \
        "${UL_OUT:-no-out}" >> "$CHECK_DIR/state/us_lead_signals.log" 2>/dev/null || true
    if [ "$(TZ=Asia/Seoul date '+%M' 2>/dev/null)" = "00" ]; then
        tail -n 500 "$CHECK_DIR/state/us_lead_signals.log" > "$CHECK_DIR/state/us_lead_signals.log.tmp" 2>/dev/null \
            && mv "$CHECK_DIR/state/us_lead_signals.log.tmp" "$CHECK_DIR/state/us_lead_signals.log" 2>/dev/null \
            || rm -f "$CHECK_DIR/state/us_lead_signals.log.tmp" 2>/dev/null
    fi
fi

# ── 텔레그램 직송 (사용량 0원 모드, 2026-11-18) ────────────────────────────
# pending_report.json이 있으면 파이썬이 폰으로 직접 보낸다(AI 안 깨움).
#   · 미국장 일일결산(KST 06:00 이후 그날 첫 보고) → 83차 7-1: **텔레그램 발송 없이 04:00 종합 보고로 통합**
#                                                    (본문은 research/.daily/absorbed_YYYYMMDD.jsonl 보관)
#   · 그 외(30분 정기·급등)                        → 발송 성공 시 pending 삭제 + quiet(exit 1)
#   · 발송 실패(설정·네트워크)                      → pending 유지 → exit 0 폴백(AI가 앱에서 보고)
# 조용한 회차에서는 전진검증 트랙 체결·청산만 새로 생겼을 때 짧게 알린다.
# 테스트 모드(US_TEST_MODE=1)에서는 절대 발송하지 않는다.
TG_RC=9
if [ "${US_TEST_MODE:-0}" != "1" ]; then
    if [ -f "$TRACK_STATE_DIR/pending_report.json" ]; then
        python3 "$CHECK_DIR/../../research/telegram_reporter.py" --market us \
            --state-dir "$TRACK_STATE_DIR" --daily-direct --delete-on-success >/dev/null 2>&1
        TG_RC=$?
    elif [ "$CHECK_RC" -eq 1 ]; then
        python3 "$CHECK_DIR/../../research/telegram_reporter.py" --market us \
            --events-only --state-dir "$TRACK_STATE_DIR" >/dev/null 2>&1
        TG_RC=$?
    fi
fi
if [ "$CHECK_RC" -eq 0 ] && { [ "$TG_RC" -eq 0 ] || [ ! -f "$TRACK_STATE_DIR/pending_report.json" ]; }; then
    CHECK_RC=1
    CHECK_TG_STATE=tg-sent
fi
# ── 커버리지 회귀 감시 연결 (2026-11-24 82차 트랙A) ─────────────────────────────
#   research/us_coverage_guard.py --light 를 **10분에 1회** 돌린다.
#   · 원천은 수신기록(bar_receipts.received_at 인덱스)만: '봉 존재'가 아니라 '제때 도착'을 세므로
#     백필로 채운 과거 구간에 속지 않는다. 콜드 실측 9초·웜 1.8초 → 60초 예산 안(예산 여유 있을 때만).
#   · 결과는 state/us_coverage_guard.json(최신) + state/us_coverage_guard.log(1줄)에만 쓴다.
#   · 종료코드는 절대 바꾸지 않는다(마지막 `|| true`). 테스트 모드에서는 돌리지 않는다.
if [ "${US_TEST_MODE:-0}" != "1" ] && [ "$CHECK_RC" -ne 2 ]; then
    [ -n "$CHECK_T0" ] && CHECK_ELAPSED=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))
    if [ "${CHECK_ELAPSED:-99}" -lt 44 ]; then
        CG_STAMP="$CHECK_DIR/state/us_coverage_guard.stamp"
        CG_NOW=$(date '+%s' 2>/dev/null || echo 0)
        CG_LAST=$(cat "$CG_STAMP" 2>/dev/null || echo 0)
        case "$CG_LAST" in ''|*[!0-9]*) CG_LAST=0 ;; esac
        if [ "$(( CG_NOW - CG_LAST ))" -ge 600 ]; then
            echo "$CG_NOW" > "$CG_STAMP" 2>/dev/null || true
            timeout 12 python3 "$CHECK_DIR/../../research/us_coverage_guard.py" --light \
                --out "$CHECK_DIR/state/us_coverage_guard.json" \
                --log "$CHECK_DIR/state/us_coverage_guard.log" >/dev/null 2>&1 || true
        fi
    fi
fi

# ── 스캔 산출물 시각·원천 해시 고정 (2026-11-24 82차 트랙A) ────────────────────
#   하루 1회, 그날 처음 여유 있는 회차에서 us_1m.db 의 sha256·행수·최대시각을
#   state/us_scan_manifest.json 에 고정한다(이미 오늘 것이 있으면 0.1초 no-op).
#   해시는 page cache 덕에 실측 0.5~2초지만, 예산이 빠듯한 회차는 timeout 12로 자른다.
if [ "${US_TEST_MODE:-0}" != "1" ] && [ "$CHECK_RC" -ne 2 ]; then
    [ -n "$CHECK_T0" ] && CHECK_ELAPSED=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))
    if [ "${CHECK_ELAPSED:-99}" -lt 44 ]; then
        timeout 12 python3 "$CHECK_DIR/../../research/us_scan_manifest.py" --limit-sec 10 >/dev/null 2>&1 || true
    fi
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
