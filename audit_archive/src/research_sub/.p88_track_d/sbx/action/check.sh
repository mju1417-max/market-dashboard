#!/bin/sh
set -e
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
CHECK_T0=$(date +%s 2>/dev/null)
set +e
python3 - <<'PY'
import json
import math
import os
import sqlite3
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

START_MONO = time.monotonic()
KST = timezone(timedelta(hours=9))
STATE_DIR = Path("state")
PORTFOLIO_PATH = STATE_DIR / "portfolio.json"
HIST_PATH = STATE_DIR / "market_history.json"
PATTERNS_PATH = STATE_DIR / "surge_patterns.json"
PENDING_PATH = STATE_DIR / "pending_report.json"
CURSOR_PATH = STATE_DIR / "collector_cursor.json"
DB_PATH = STATE_DIR / "upbit_1m.db"

TP_PCT = 5.0
SL_PCT = -3.0
MAX_HOURS = 24.0
MAX_POSITIONS = 3
POSITION_KRW = 1_000_000
CANDLE_TIME_BUDGET_SEC = 16.0
PACE_SEC = 0.143  # ~7 req/s token-bucket pacing (300 markets ≈ 43s)
CANDLE_COUNT_MAX = 200          # 업비트 1회 최대 1분봉 수
CANDLE_COUNT_MIN = 5            # 증분 요청 하한(비는 분 몇 개는 덮는다)
FULL_REFETCH_GAP_MIN = 180      # 이만큼(분) 밀린 마켓은 count=200 전량 재수집
API_HOST = "api.upbit.com"


def load_json(path, default):
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return default


def save_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


_API_STATE = {"conn": None, "requests": 0, "status": {}, "net_errors": 0, "last_status": None}


def _api_count(status):
    """23차 P1: 응답 상태코드별 계수(429 관측성). 수집 로직에는 관여하지 않는다."""
    _API_STATE["requests"] += 1
    key = str(status)
    _API_STATE["status"][key] = _API_STATE["status"].get(key, 0) + 1
    _API_STATE["last_status"] = key


def _api_stats():
    return {"requests": int(_API_STATE["requests"]),
            "status_counts": dict(sorted(_API_STATE["status"].items())),
            "http_429": int(_API_STATE["status"].get("429", 0)),
            "net_errors": int(_API_STATE["net_errors"]),
            "last_status": _API_STATE["last_status"]}


def _merge_counts(prev, cur):
    """누적 상태코드 계수 — 이전 커서 값에 이번 회차를 더한다(관측성 전용)."""
    out = {}
    for src in (prev or {}, cur or {}):
        for k, v in src.items():
            try:
                out[str(k)] = int(out.get(str(k), 0)) + int(v)
            except (TypeError, ValueError):
                continue
    return dict(sorted(out.items()))


def _api_get(path):
    """api.upbit.com GET — 연결을 재사용한다(요청마다 TLS 핸드셰이크를 다시 하지 않는다).

    새 연결이면 요청당 실측 0.63초(count=200)/0.39초(count=5)였고, keep-alive 로는
    0.13초였다. 15초 수집 예산 안에서 마켓 수가 그대로 3~5배가 된다.
    실패하면 연결을 버리고 새 연결로 1회만 재시도한다(재시도도 실패하면 예외).
    """
    import http.client
    for attempt in (0, 1):
        got_status = None
        try:
            conn = _API_STATE["conn"]
            if conn is None:
                conn = http.client.HTTPSConnection(API_HOST, timeout=12)
                _API_STATE["conn"] = conn
            conn.request("GET", path, headers={
                "Accept": "application/json",
                "Accept-Encoding": "identity",
                "User-Agent": "UpbitPaperCheck/2.0",
            })
            resp = conn.getresponse()
            got_status = int(resp.status)
            _api_count(resp.status)
            if resp.status != 200:
                raise ValueError("HTTP %s" % resp.status)
            if resp.getheader("Content-Encoding", "identity") != "identity":
                raise ValueError("unsupported response encoding")
            raw = resp.read(2_097_153)
            if len(raw) > 2_097_152:
                raise ValueError("response too large")
            return json.loads(raw.decode("utf-8"))
        except Exception:
            try:
                if _API_STATE["conn"] is not None:
                    _API_STATE["conn"].close()
            except Exception:
                pass
            _API_STATE["conn"] = None
            if got_status is None:
                _API_STATE["net_errors"] += 1      # 응답을 받지 못한 실패(연결·타임아웃 등)
            if attempt:
                raise


def fetch_json(url):
    parts = urllib.parse.urlsplit(url)
    if parts.netloc == API_HOST:
        return _api_get(parts.path + (("?" + parts.query) if parts.query else ""))
    req = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "Accept-Encoding": "identity",
            "User-Agent": "UpbitPaperCheck/2.0",
        },
    )
    with urllib.request.urlopen(req, timeout=12) as resp:
        if resp.headers.get("Content-Encoding", "identity") != "identity":
            raise ValueError("unsupported response encoding")
        raw = resp.read(2_097_153)
    if len(raw) > 2_097_152:
        raise ValueError("response too large")
    return json.loads(raw.decode("utf-8"))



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
                         % 'market', pairs)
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
            market TEXT NOT NULL,
            ts_utc TEXT NOT NULL,
            ts_kst TEXT NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL,
            trade_price REAL NOT NULL,
            PRIMARY KEY (market, ts_utc)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS fetch_log (
            market TEXT PRIMARY KEY,
            last_fetched_at TEXT,
            status TEXT NOT NULL,
            error_msg TEXT,
            candles_saved INTEGER DEFAULT 0,
            earliest_kst TEXT,
            latest_kst TEXT
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS bar_receipts (
            market TEXT NOT NULL,
            bar_ts INTEGER NOT NULL,
            received_at INTEGER NOT NULL,
            PRIMARY KEY(market, bar_ts)
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS ix_bar_receipts_at ON bar_receipts(received_at)")
    conn.commit()


def candle_count(conn, market, now_utc):
    """증분 요청 크기 = min(200, max(5, 마지막 봉 이후 경과 분 + 3)).

    `to=`(지정 시각 **이전** 조회)는 절대 쓰지 않는다. count 만 주면 항상 지금 기준
    최신 N개 봉이 내려오므로, 마지막 봉 이후 경과 분을 덮는 만큼만 받으면 된다.
    180분 이상 밀렸거나(장기 공백) DB에 봉이 없는 신규 마켓이면 count=200 전량.
    반환: (요청 count, 경과 분 또는 None)
    """
    row = conn.execute("SELECT MAX(ts_utc) FROM candles_1m WHERE market = ?", (market,)).fetchone()
    last = row[0] if row else None
    if not last:
        return CANDLE_COUNT_MAX, None
    try:
        last_dt = datetime.strptime(str(last)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return CANDLE_COUNT_MAX, None
    elapsed = (now_utc - last_dt).total_seconds() / 60.0
    if elapsed < 0:
        elapsed = 0.0
    if elapsed >= FULL_REFETCH_GAP_MIN:
        return CANDLE_COUNT_MAX, elapsed
    return int(min(CANDLE_COUNT_MAX, max(CANDLE_COUNT_MIN, elapsed + 3))), elapsed


try:
    if PENDING_PATH.exists():
        pending = load_json(PENDING_PATH, None)
        if isinstance(pending, dict) and pending:
            print(json.dumps(pending, ensure_ascii=False))
            sys.exit(0)

    now = datetime.now(KST)
    now_utc = datetime.now(timezone.utc)
    current_minute_utc = now_utc.replace(second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%S")
    today_str = now.strftime("%Y-%m-%d")

    # 06:00~06:04 검수팩(~21s) 창에는 아직 오늘치가 없으면 1분봉 수집 예산을 22초로 줄여
    # 전체 check.sh가 60초 상한을 넘지 않게 한다.
    #   (2026-11-24 83차 7-1: 08:30 아침브리핑은 04시 보고로 통합돼 별도 발송이 없다 →
    #    같은 이유로 08:30 수집 예산 축소도 없앴다.)
    if now.hour == 6 and now.minute < 5:
        _ap = load_json(STATE_DIR / "telegram_audit.json", {})
        if _ap.get("audit_pack_date") != today_str:
            CANDLE_TIME_BUDGET_SEC = 12.0

    portfolio = load_json(
        PORTFOLIO_PATH,
        {
            "created_at": now.isoformat(),
            "last_daily_report_date": None,
            "open_positions": [],
            "closed_trades": [],
            "stats": {"total_trades": 0, "wins": 0, "losses": 0, "total_pnl_krw": 0},
        },
    )
    hist = load_json(HIST_PATH, {"prev_snapshot": {}, "prev_time": None})
    patterns = load_json(PATTERNS_PATH, {"surges": []})

    # KRW markets only (BTC/USDT markets explicitly excluded)
    markets = fetch_json("https://api.upbit.com/v1/market/all?isDetails=true")
    if not isinstance(markets, list) or not markets:
        raise ValueError("invalid markets response")
    krw = {
        m["market"]: m
        for m in markets
        if isinstance(m, dict)
        and str(m.get("market", "")).startswith("KRW-")
        and m.get("market_warning") != "CAUTION"
    }
    if not krw:
        raise ValueError("no KRW markets found")

    codes = ",".join(krw.keys())
    tickers = fetch_json(f"https://api.upbit.com/v1/ticker?markets={codes}")
    if not isinstance(tickers, list) or not tickers:
        raise ValueError("invalid tickers response")
    ticker_map = {}
    for t in tickers:
        p = t.get("trade_price")
        if type(p) not in (int, float) or not math.isfinite(p) or p <= 0:
            raise ValueError(f"invalid trade_price for {t.get('market')}")
        ticker_map[t["market"]] = t

    # Track 1: 15m snapshot & surge detection
    prev_snap = hist.get("prev_snapshot", {})
    if prev_snap:
        for t in tickers:
            m = t["market"]
            if m in ("KRW-USDT", "KRW-USDC") or m not in prev_snap:
                continue
            prev = prev_snap[m]
            prev_p = prev["price"]
            cur_p = t["trade_price"]
            if prev_p >= 10:
                jump_pct = (cur_p / prev_p - 1.0) * 100.0
                if jump_pct >= 5.0 and t["acc_trade_price_24h"] >= 3e9:
                    patterns["surges"].append({
                        "market": m,
                        "name": krw[m]["korean_name"],
                        "detected_at": now.isoformat(),
                        "jump_pct_since_prev": round(jump_pct, 2),
                        "prev_price": prev_p,
                        "cur_price": cur_p,
                        "pre_chg_24h": prev["chg_24h"],
                        "pre_vol_억": prev["vol_억"],
                        "pre_pos_in_day": prev["pos_in_day"],
                        "cur_vol_억": round(t["acc_trade_price_24h"] / 1e8),
                    })

    patterns["surges"] = patterns["surges"][-200:]
    save_json(PATTERNS_PATH, patterns)

    new_snap = {}
    for t in tickers:
        m = t["market"]
        if m in krw:
            high, low, price = t["high_price"], t["low_price"], t["trade_price"]
            pos_day = (price - low) / (high - low) if high > low else 0.5
            new_snap[m] = {
                "price": price,
                "chg_24h": round(t["signed_change_rate"] * 100.0, 2),
                "vol_억": round(t["acc_trade_price_24h"] / 1e8),
                "pos_in_day": round(pos_day, 2),
            }
    save_json(HIST_PATH, {"prev_time": now.isoformat(), "prev_snapshot": new_snap})

    # Settle & open paper positions
    closed_now = []
    still_open = []
    for pos in portfolio["open_positions"]:
        m = pos["market"]
        t = ticker_map.get(m)
        if not t:
            still_open.append(pos)
            continue
        cur_price = t["trade_price"]
        entry_price = pos["entry_price"]
        pnl_pct = (cur_price / entry_price - 1.0) * 100.0
        entry_dt = datetime.fromisoformat(pos["entry_time"])
        held_hours = (now - entry_dt).total_seconds() / 3600.0

        reason = None
        if pnl_pct >= TP_PCT:
            reason = f"익절 (+{TP_PCT}%)"
        elif pnl_pct <= SL_PCT:
            reason = f"손절 ({SL_PCT}%)"
        elif held_hours >= MAX_HOURS:
            reason = "24시간 만기 청산"

        if reason:
            pnl_krw = round(POSITION_KRW * (pnl_pct / 100.0))
            trade = {
                **pos,
                "exit_price": cur_price,
                "exit_time": now.isoformat(),
                "pnl_pct": round(pnl_pct, 2),
                "pnl_krw": pnl_krw,
                "reason": reason,
            }
            portfolio["closed_trades"].append(trade)
            closed_now.append(trade)
            portfolio["stats"]["total_trades"] += 1
            if pnl_pct > 0:
                portfolio["stats"]["wins"] += 1
            else:
                portfolio["stats"]["losses"] += 1
            portfolio["stats"]["total_pnl_krw"] += pnl_krw
        else:
            pos["last_price"] = cur_price
            pos["unrealized_pct"] = round(pnl_pct, 2)
            pos["last_checked"] = now.isoformat()
            still_open.append(pos)

    portfolio["open_positions"] = still_open

    open_markets = {p["market"] for p in portfolio["open_positions"]}
    slots = MAX_POSITIONS - len(portfolio["open_positions"])
    entered_now = []

    if slots > 0:
        cands = []
        for t in tickers:
            m = t["market"]
            if m not in krw or m in ("KRW-USDT", "KRW-USDC") or m in open_markets:
                continue
            vol_krw = t["acc_trade_price_24h"]
            chg = t["signed_change_rate"] * 100.0
            high, low, price = t["high_price"], t["low_price"], t["trade_price"]
            pos_day = (price - low) / (high - low) if high > low else 0.5
            if vol_krw >= 8e9 and 2.0 <= chg <= 8.0 and pos_day >= 0.65:
                cands.append((vol_krw, chg, pos_day, t))

        cands.sort(key=lambda x: (x[2] * 0.5 + min(x[1] / 15.0, 1.0) * 0.5), reverse=True)
        top_cands = cands[:10]

        if top_cands:
            ob_codes = ",".join(x[3]["market"] for x in top_cands)
            obs = fetch_json(f"https://api.upbit.com/v1/orderbook?markets={ob_codes}")
            if not isinstance(obs, list):
                raise ValueError("invalid orderbook response")
            ob_map = {o["market"]: o for o in obs}

            for vol_krw, chg, pos_day, t in top_cands:
                if len(entered_now) >= slots:
                    break
                m = t["market"]
                ob = ob_map.get(m, {})
                bid_sz = ob.get("total_bid_size", 0)
                ask_sz = ob.get("total_ask_size", 1)
                ratio = bid_sz / ask_sz if ask_sz else 0
                if ratio >= 1.5:
                    pos = {
                        "market": m,
                        "name": krw[m]["korean_name"],
                        "entry_price": t["trade_price"],
                        "entry_time": now.isoformat(),
                        "entry_chg_24h": round(chg, 2),
                        "entry_vol_억": round(vol_krw / 1e8),
                        "entry_bid_ask_ratio": round(ratio, 2),
                        "last_price": t["trade_price"],
                        "unrealized_pct": 0.0,
                        "last_checked": now.isoformat(),
                    }
                    portfolio["open_positions"].append(pos)
                    entered_now.append(pos)

    # Track 2: Chunked 1m candle collection across ALL KRW markets into SQLite
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30.0)
    conn.execute("PRAGMA busy_timeout=30000")
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.OperationalError:
        pass
    init_db(conn)

    all_markets = sorted(krw.keys())
    cursor_state = load_json(CURSOR_PATH, {"next_idx": 0, "total_cycles": 0})
    idx = cursor_state.get("next_idx", 0) % len(all_markets)
    cycles = cursor_state.get("total_cycles", 0)
    batch_processed = 0
    batch_errors = 0
    req_counts = []          # 증분 요청 크기(실측 보고용)
    full_refetch = 0
    priority_fetched = 0

    # Prioritize forward-tracker pending/open symbols so 5m confirmation candles arrive on time
    # UPBIT_S1 / GEN2 / GEN3 장부는 2026-11-19부터 채점 액션(📊-업비트-전진검증-채점/state)이
    # 소유한다. 여기서는 그 폴더를 **읽기만** 해서 우선 수집 목록만 뽑는다(양쪽 폴더 모두 확인).
    ft_dirs = [STATE_DIR,
               Path(os.path.abspath(os.path.join("..", "📊-업비트-전진검증-채점", "state")))]
    ft_priority = []
    for ft_dir in ft_dirs:
        for ft_name in ("forward_trades.json", "forward_trades_gen2.json",
                        "forward_trades_gen3.json"):
            ft_state = load_json(ft_dir / ft_name, {})
            for bucket in ("pending", "open"):
                for item in ft_state.get(bucket, []):
                    sym = item.get("symbol")
                    if sym and sym in krw and sym not in ft_priority:
                        ft_priority.append(sym)

    # ── 우선 감시 확대(2026-11-20 18차 운영반영) ─────────────────────────────
    # 왜: 급등·체결은 거래대금 상위에서 나는데, 302마켓 순환은 종목별 재방문이 4~15분이라
    #     그 종목의 60분 전방 라벨·122봉 연속이 끊겼다(실측: DEV 122봉 연속 24종목).
    # 어떻게: 회차마다 **동적으로** ① 전진검증 장부(보유·대기) 종목 → ② 24h 거래대금 상위
    #     PRIORITY_TOP_N 종목을 우선 감시한다(최대 PRIORITY_MAX). 나머지 마켓 순환은 그대로.
    #     우선 감시도 같은 45초 예산(START_MONO) 안에서 돌므로 60초 상한을 넘기지 않는다.
    #     합성 0거래 봉은 만들지 않고 거래소가 준 봉만 INSERT OR IGNORE 로 넣는다.
    PRIORITY_TOP_N = 72
    PRIORITY_MAX = 80
    prio = [m for m in ft_priority if m in krw and m not in ("KRW-USDT", "KRW-USDC")]
    n_ft_prio = len(prio)
    if len(prio) < PRIORITY_TOP_N:
        for t in sorted(tickers, key=lambda x: x.get("acc_trade_price_24h", 0.0) or 0.0,
                        reverse=True):
            pm_ = t["market"]
            if pm_ not in krw or pm_ in ("KRW-USDT", "KRW-USDC") or pm_ in prio:
                continue
            prio.append(pm_)
            if len(prio) >= PRIORITY_TOP_N:
                break
    prio = prio[:PRIORITY_MAX]
    priority_targets = len(prio)
    # 22차 P0-4: 이번 회차에 **조회를 마친 마켓** 집합. 우선 감시에서 받은 종목을
    #   순환 배치가 다시 받지 않게 한다(수정 전 실측: 회차 297요청 중 44~50건이 같은 마켓 중복).
    fetched_now = set()      # 조회 성공(=응답이 정상 리스트)한 마켓
    skipped_dup = 0          # 순환에서 건너뛴 중복 마켓 수
    walked = 0               # 커서가 지난 마켓 수(스킵 포함)

    def _prio_count(cnt):
        """우선 감시 최소 창 — max(6, 경과분+3), 상한 200(거래소 1회 최대)."""
        return int(min(CANDLE_COUNT_MAX, max(6, cnt)))

    for pm in prio:
        if (time.monotonic() - START_MONO) >= CANDLE_TIME_BUDGET_SEC:
            break
        _req_t0 = time.monotonic()
        try:
            cnt_req, gap_min = candle_count(conn, pm, now_utc)
            cnt_req = _prio_count(cnt_req)
            req_counts.append(cnt_req)
            if gap_min is None or gap_min >= FULL_REFETCH_GAP_MIN:
                full_refetch += 1
            candles = fetch_json(f"https://api.upbit.com/v1/candles/minutes/1?market={pm}&count={cnt_req}")
            if isinstance(candles, list):
                rows = [
                    (pm, c["candle_date_time_utc"], c["candle_date_time_kst"],
                     float(c["opening_price"]), float(c["high_price"]),
                     float(c["low_price"]), float(c["trade_price"]),
                     float(c["candle_acc_trade_volume"]), float(c["candle_acc_trade_price"]))
                    for c in candles
                    if c.get("candle_date_time_utc") and c["candle_date_time_utc"] < current_minute_utc
                ]
                if rows:
                    conn.executemany(
                        """INSERT OR IGNORE INTO candles_1m
                           (market, ts_utc, ts_kst, open, high, low, close, volume, trade_price)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                        rows,
                    )
                    record_receipts(conn, rows, 0, 1, lambda t: datetime.strptime(
                        str(t), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
                    priority_fetched += 1
                fetched_now.add(pm)      # 회차 조회 완료 집합(순환에서 건너뛴다)
        except Exception:
            pass
        _rem = PACE_SEC - (time.monotonic() - _req_t0)
        if _rem > 0:
            time.sleep(_rem)

    # ── 수집 단계 구분(2026-11-26 GPT #17871 3순위) ────────────────────────────
    #   ① realtime(16초): 우선 감시 + 순환 — "제때 수신"이 목적인 구간이라 예산을 깎지 않는다.
    #   ② backfill(최대 22초): 16초가 끝나고 전체 60초 상한에 종료 여유가 남아 있으면
    #      같은 순환을 이어서 돌려 밀린 마켓을 따라잡는다. 남은 작업 위치(resume_idx)와
    #      못 돈 마켓 수를 collector_cursor.json 에 남겨 다음 회차가 그 자리에서 잇는다.
    #      22초인 이유(실측 2026-11-26): 후처리 꼬리(집계·보고·복제)가 7~43초로 흔들린다.
    #      22 + 꼬리 허용 18 + 복제 5 = 45초로 60초에 15초 여유. 꼬리가 큰 날은 백필을 안 연다.
    BACKFILL_UNTIL_SEC = 22.0
    COLLECT = {"end": CANDLE_TIME_BUDGET_SEC, "phase": "realtime"}
    # 중복 실행 가드: 직전 수집 회차가 3분 안에 있었으면(수동 check·예약 재시도) 백필을 열지 않는다.
    #   두 수집기가 겹치면 SQLite 쓰기 잠금 대기(busy_timeout 30초)로 회차가 60초 상한까지 늘어난다
    #   (2026-11-26 07:54 실측: 수동 check 와 예약 회차가 겹쳐 56초).
    _skip_backfill = False
    _tail_est = None
    try:
        _lr = cursor_state.get("last_run_at")
        if _lr:
            _d = datetime.fromisoformat(str(_lr))
            if _d.tzinfo is None:
                _d = _d.replace(tzinfo=KST)
            _skip_backfill = (now - _d).total_seconds() < 180
        # 직전 회차의 **후처리 꼬리**(집계·보고·복제) 실측 — 이 값이 큰 날은 백필을 열지 않는다.
        #   실측(2026-11-26): 꼬리는 7~43초로 흔들렸다(NFS·동시 읽기 경합).
        #   22초(백필 상한) + 18초(꼬리 허용) + 5초(복제 동기화) = 45초로 60초에 15초 여유를 둔다.
        _le = float(cursor_state.get("last_elapsed_s") or 0)
        _lc = float(cursor_state.get("last_collect_end_s") or 0)
        if _le > 0 and _lc > 0:
            _tail_est = round(_le - _lc, 1)
            if _tail_est > 18.0 or _le + (BACKFILL_UNTIL_SEC - CANDLE_TIME_BUDGET_SEC) > 50.0:
                _skip_backfill = True
    except Exception:
        _skip_backfill = False

    def _collect_end():
        """이번 회차 수집 마감(초). 실시간 예산이 끝나면 백필 구간을 **한 번만** 연다."""
        el = time.monotonic() - START_MONO
        if (el >= COLLECT["end"] and COLLECT["phase"] == "realtime" and el < BACKFILL_UNTIL_SEC
                and not _skip_backfill):
            COLLECT["end"] = BACKFILL_UNTIL_SEC
            COLLECT["phase"] = "backfill"
        return COLLECT["end"]

    while (time.monotonic() - START_MONO) < _collect_end():
        # 종료 조건: ① 모든 마켓을 이번 회차에 조회했거나 ③ 안전 상한(3바퀴) 도달
        if len(fetched_now) >= len(all_markets) or batch_processed + skipped_dup >= 3 * len(all_markets):
            break
        m = all_markets[idx]
        idx = (idx + 1) % len(all_markets)
        walked += 1
        if idx == 0:
            cycles += 1
        if m in fetched_now:
            skipped_dup += 1          # 우선 감시에서 이미 받은 마켓 — API 호출 없이 커서만 넘긴다
            continue
        _req_t0 = time.monotonic()
        try:
            cnt_req, gap_min = candle_count(conn, m, now_utc)
            req_counts.append(cnt_req)
            if gap_min is None or gap_min >= FULL_REFETCH_GAP_MIN:
                full_refetch += 1
            candles = fetch_json(f"https://api.upbit.com/v1/candles/minutes/1?market={m}&count={cnt_req}")
            if not isinstance(candles, list):
                raise ValueError("invalid candles response")
            rows = []
            for c in candles:
                ts_u = c.get("candle_date_time_utc", "")
                if not ts_u or ts_u >= current_minute_utc:
                    continue  # Exclude in-progress candle
                rows.append((
                    m,
                    ts_u,
                    c["candle_date_time_kst"],
                    float(c["opening_price"]),
                    float(c["high_price"]),
                    float(c["low_price"]),
                    float(c["trade_price"]),
                    float(c["candle_acc_trade_volume"]),
                    float(c["candle_acc_trade_price"]),
                ))
            if rows:
                conn.executemany(
                    "INSERT OR IGNORE INTO candles_1m (market, ts_utc, ts_kst, open, high, low, close, volume, trade_price) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    rows,
                )
                record_receipts(conn, rows, 0, 1, lambda t: datetime.strptime(
                    str(t), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
            fetched_now.add(m)        # 조회 완료 — 이번 회차에 다시 받지 않는다
            cur = conn.execute(
                "SELECT COUNT(*), MIN(ts_kst), MAX(ts_kst) FROM candles_1m WHERE market = ?",
                (m,),
            ).fetchone()
            conn.execute(
                """INSERT INTO fetch_log (market, last_fetched_at, status, error_msg, candles_saved, earliest_kst, latest_kst)
                   VALUES (?, ?, 'ok', NULL, ?, ?, ?)
                   ON CONFLICT(market) DO UPDATE SET
                     last_fetched_at=excluded.last_fetched_at,
                     status='ok',
                     error_msg=NULL,
                     candles_saved=excluded.candles_saved,
                     earliest_kst=excluded.earliest_kst,
                     latest_kst=excluded.latest_kst""",
                (m, now.isoformat(), cur[0], cur[1], cur[2]),
            )
        except Exception as ce:
            batch_errors += 1
            conn.execute(
                """INSERT INTO fetch_log (market, last_fetched_at, status, error_msg)
                   VALUES (?, ?, 'error', ?)
                   ON CONFLICT(market) DO UPDATE SET
                     last_fetched_at=excluded.last_fetched_at,
                     status='error',
                     error_msg=excluded.error_msg""",
                (m, now.isoformat(), str(ce)[:200]),
            )

        batch_processed += 1
        _rem = PACE_SEC - (time.monotonic() - _req_t0)
        if _rem > 0:
            time.sleep(_rem)

    conn.commit()
    # 2026-11-26 #17871: **수집 구간의 진짜 종료**를 여기서 확정한다. 뒤의 집계(COUNT(*) 등)는
    #   회차 후처리 꼬리(tail)이고, 예산 판단은 이 두 값을 따로 바야 할 수 있다.
    COLLECT["end_s"] = round(time.monotonic() - START_MONO, 1)
    db_stats = conn.execute("SELECT COUNT(*), COUNT(DISTINCT market) FROM candles_1m").fetchone()
    err_cnt = conn.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0]
    # 27차 P0-A: 대시보드 푸시는 **다른 액션**(📊-업비트-전진검증-채점, 자기 state/ 밖 쓰기 금지)에서 돈다.
    #   이 DB 는 journal_mode=WAL 이라 밖에서 read-only 로 열면 -shm 을 만들지 못해 실패할 수 있다(2026-11-20 관측).
    #   수집기가 자기 state/ 에 통계 1장을 남기고, 대시보드는 그 파일만 읽는다(추가 비용 ~0, AI 호출 0).
    try:
        _f = conn.execute(
            "SELECT COALESCE(SUM(candles_saved),0), COUNT(*), "
            "COUNT(CASE WHEN status='ok' THEN 1 END), "
            "COUNT(CASE WHEN candles_saved>0 THEN 1 END), MAX(last_fetched_at), "
            "MIN(earliest_kst), MAX(latest_kst) FROM fetch_log").fetchone()
        save_json(STATE_DIR / "dashboard_stats.json", {
            "schema": 1,
            "generated_at": now.isoformat(),
            "candles_1m": int(_f[0]),
            "symbols": int(_f[3]),
            "fetch_rows": int(_f[1]),
            "fetch_ok": int(_f[2]),
            "last_fetched_at": _f[4],
            "first_candle_kst": _f[5],
            "last_candle_kst": _f[6],
            "errors": int(err_cnt),
            "db_bytes": DB_PATH.stat().st_size if DB_PATH.exists() else 0,
        })
    except Exception as _de:
        print("dashboard_stats_skip:%s" % type(_de).__name__)
    conn.close()

    save_json(CURSOR_PATH, {
        "next_idx": idx,
        "total_cycles": cycles,
        "last_batch_processed": batch_processed,
        "last_batch_errors": batch_errors,
        "last_unique_fetched": len(fetched_now),
        "last_dedup_skipped": skipped_dup,
        "last_walked": walked,
        "last_missing_markets": sorted(set(all_markets) - fetched_now),
        "last_api_candle_requests": len(req_counts),
        # 23차 P1 — HTTP 응답코드 계수(429 관측성). 수집 동작은 변경하지 않는다.
        "last_api_requests": _API_STATE["requests"],
        "last_http_status_counts": _api_stats()["status_counts"],
        "last_http_429_count": _api_stats()["http_429"],
        "last_net_errors": _API_STATE["net_errors"],
        "http_429_total": int(cursor_state.get("http_429_total", 0)) + _api_stats()["http_429"],
        "http_requests_total": int(cursor_state.get("http_requests_total", 0)) + _API_STATE["requests"],
        "http_status_total": _merge_counts(cursor_state.get("http_status_total"), _api_stats()["status_counts"]),
        "last_priority_fetched": priority_fetched,
        "last_priority_targets": priority_targets,
        "last_priority_ft": n_ft_prio,
        "last_count_avg": round(sum(req_counts) / float(len(req_counts)), 1) if req_counts else 0,
        "last_full_refetch": full_refetch,
        "last_run_at": now.isoformat(),
        "collect_phase": COLLECT["phase"],
        "collect_skip_backfill": int(_skip_backfill),
        "collect_end_s": COLLECT.get("end_s"),
        "last_collect_end_s": COLLECT.get("end_s"),
        "tail_est_s": _tail_est,
        "block_elapsed_s": round(time.monotonic() - START_MONO, 1),
        "last_elapsed_s": round(time.monotonic() - START_MONO, 1),
        "collect_budget_s": COLLECT["end"],
        "collect_remaining_markets": max(0, len(all_markets) - len(fetched_now)),
        "resume_idx": idx,
    })

    daily_due = (9 <= now.hour < 13) and (portfolio.get("last_daily_report_date") != today_str)
    slot_key = f"{today_str}-{now.hour:02d}-{now.minute // 30}"
    last_slot = portfolio.get("last_report_slot")
    last_surge_count = portfolio.get("last_reported_surge_count", 0)
    new_surge_count = len(patterns["surges"]) - last_surge_count
    periodic_due = (last_slot != slot_key) or (new_surge_count >= 5)

    if daily_due:
        portfolio["last_daily_report_date"] = today_str
    if periodic_due:
        portfolio["last_report_slot"] = slot_key
        portfolio["last_reported_surge_count"] = len(patterns["surges"])

    save_json(PORTFOLIO_PATH, portfolio)

    if closed_now or daily_due or periodic_due:
        report = {
            "timestamp": now.strftime("%Y-%m-%d %H:%M KST"),
            "daily_due": daily_due,
            "periodic_due": periodic_due,
            "new_surges_since_last_report": max(0, new_surge_count),
            "closed_now": closed_now,
            "entered_now": entered_now,
            "open_positions": portfolio["open_positions"],
            "stats": portfolio["stats"],
            "total_surge_samples": len(patterns["surges"]),
            "db_1m_summary": {
                "scope": "KRW markets only (BTC/USDT excluded)",
                "total_candles": db_stats[0],
                "markets_with_data": db_stats[1],
                "total_krw_markets": len(all_markets),
                "completed_full_cycles": cycles,
                "fetch_errors_count": err_cnt,
                "markets_this_run": batch_processed,
                "unique_markets_this_run": len(fetched_now),
                "dedup_skipped": skipped_dup,
                "count_avg": round(sum(req_counts) / float(len(req_counts)), 1) if req_counts else 0,
                "full_refetch": full_refetch,
                "priority_targets": priority_targets,
                "priority_fetched": priority_fetched,
                "priority_ft": n_ft_prio,
            },
        }
        save_json(PENDING_PATH, report)
        print(json.dumps(report, ensure_ascii=False))
        sys.exit(0)

    sys.exit(1)

except (OSError, ValueError, TypeError, KeyError, sqlite3.Error) as error:
    print(f"Upbit check failed: {error}", file=sys.stderr)
    sys.exit(2)
PY

# 전진검증 채점(UPBIT_S1·GEN2·GEN3)은 2026-11-19 분리됐다 → 📊-업비트-전진검증-채점/check.sh
# (5분·무과금·AI 0). 이 액션은 1분봉 수집·모의투자 정산·정기 보고만 하고, 장부는 그 액션이 쓴다.
# 분리 이유: 수집(45초) + 채점 3트랙 + 이벤트 알림 + 대시보드 푸시가 50~53초까지 차서 60초 상한에
# 근접했다. 채점·알림·푸시를 옮겨 이 check.sh를 ~46초(여유 +14초)로 유지한다.
CHECK_RC=$?
CHECK_TG_STATE=""
CHECK_ELAPSED=0
if [ -n "$CHECK_T0" ]; then
    CHECK_ELAPSED=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))
fi

# ── WAL 일관 복제본 증분 동기화 (30차 P0-B, 2026-11-20) ────────────────────────
#  왜 여기인가: 이 저장소의 WAL DB(upbit_1m.db)는 **자기 state/ 에 쓰기가 가능한 이 회차**에서만
#   db+-wal+-shm 을 떼어내지 않고 일관된 복제본을 만들 수 있다(다른 샌드박스는 읽기전용이라 -shm 조차
#   못 만든다). 그래서 수집기가 자기 트랜잭션으로 증분 동기화한다(매회 0.2~1초, 60종목 단위 commit).
#  안전장치(중요): 남은 시간이 없으면 아예 시작하지 않는다(elapsed<48초). `timeout 9` 로 강제 상한.
#   실측: 이 회차는 보통 46~49초에 끝나므로 상한 60초 안에서 7초를 쓴다(일반 실행 0.3초).
#   31차 P0-5: 같은 회차에 원본-복제본 컷오프 비교(워터마크·종목별 최신시각·행수·schema, 실측 4.1초)를
#   넣었다. 예산을 넘기면 비교 쿼리만 중단하고 manifest 는 그대로 쓴다(게이트 unknown → 복제본 유지).
#   이 블록은 어떤 경우에도 종료코드를 바꾸지 않는다(마지막 `|| true`). 실패 시 이전 복제본이 그대로 남고,
#   manifest 가 오래되면 읽는 쪽(wal_replica.resolve_reader)이 원본 DB 로 폴백한다.
REPLICA_LOG="$CHECK_DIR/state/replica_sync.log"
REPLICA_DB="$CHECK_DIR/state/upbit_1m.replica.db"
REPLICA_DB_ABS="$(cd "$CHECK_DIR" && pwd)/state/upbit_1m.db"
if [ "$CHECK_ELAPSED" -lt 52 ]; then
    REPLICA_VERIFY="none"
    case "$(TZ=Asia/Seoul date '+%M' 2>/dev/null)" in
        00|01|02) REPLICA_VERIFY="sample" ;;   # 매시 00~02분 회차만 복제본을 읽어 표본 대조
    esac
    if [ -f "$REPLICA_DB" ]; then
        printf '%s ' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)" >> "$REPLICA_LOG" 2>/dev/null || true
        timeout 5 python3 "$CHECK_DIR/../../research/wal_replica.py" --sync "$REPLICA_DB_ABS" \
            --budget-s 3.5 --verify "$REPLICA_VERIFY" --quiet 2>&1 \
            | python3 -c 'import sys,json;
d=sys.stdin.read();
try:
    j=json.loads(d);
    c=j.get("cutoff") or {}; g=j.get("cutoff_gate") or {};
    print("status=%s copied=%s inserted=%s sec=%s defects=%s cutoff=%s lag=%s rows_delta=%s gate=%s" % (j.get("status"), (j.get("checks") or {}).get("markets_copied"), (j.get("checks") or {}).get("rows_inserted"), j.get("seconds"), (j.get("defects") or []), c.get("verdict"), c.get("watermark_lag_sec"), c.get("rows_delta"), g.get("state")))
except Exception: print("no-json")
' >> "$REPLICA_LOG" 2>/dev/null || printf 'sync-fail rc=%s\n' "$?" >> "$REPLICA_LOG" 2>/dev/null || true
    else
        printf '%s replica_missing(needs_seed)\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)" >> "$REPLICA_LOG" 2>/dev/null || true
    fi
else
    printf '%s replica_skip:budget(elapsed=%ss)\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)" "$CHECK_ELAPSED" >> "$REPLICA_LOG" 2>/dev/null || true
fi
# 로그 무한 증가 방지 — 매시 00분 회차에 500줄로 줄인다.
if [ "$(TZ=Asia/Seoul date '+%M' 2>/dev/null)" = "00" ]; then
    tail -n 500 "$REPLICA_LOG" > "$REPLICA_LOG.tmp" 2>/dev/null \
        && mv "$REPLICA_LOG.tmp" "$REPLICA_LOG" 2>/dev/null || rm -f "$REPLICA_LOG.tmp" 2>/dev/null
fi

# ── 텔레그램 직송 (사용량 0원 모드, 2026-11-18) ────────────────────────────
# pending_report.json이 있으면 파이썬이 폰으로 직접 보낸다(AI 안 깨움).
#   · daily_due(09~13시 하루 1번 마감 결산)  → 83차 7-1: **텔레그램 발송 없이 04:00 종합 보고로 통합**
#                                          (본문은 research/.daily/absorbed_YYYYMMDD.jsonl 보관)
#   · 그 외(30분 정기·급등·체결)             → 발송 성공 시 pending 삭제 + quiet(exit 1)
#   · 발송 실패(설정·네트워크)                 → pending 유지 → exit 0 폴백(AI가 앱에서 보고)
# 전진검증 체결·청산 속보는 📊-업비트-전진검증-채점 액션이 따로 보낸다(여기서는 다루지 않는다).
TG_RC=9
if [ -f "$CHECK_DIR/state/pending_report.json" ]; then
    python3 "$CHECK_DIR/../../research/telegram_reporter.py" --market upbit \
        --state-dir "$CHECK_DIR/state" --daily-direct --delete-on-success >/dev/null 2>&1
    TG_RC=$?
fi
if [ "$CHECK_RC" -eq 0 ] && { [ "$TG_RC" -eq 0 ] || [ ! -f "$CHECK_DIR/state/pending_report.json" ]; }; then
    CHECK_RC=1
    CHECK_TG_STATE=tg-sent
fi

# 06:00 일일 검수팩(내부 파일 전용) + 08:30 아침브리핑(04시 보고로 통합 — 발송 없음).
# 83차 7-1(2026-11-24): 검수팩은 research/.daily/audit_pack_YYYYMMDD.md 로만 저장,
# 아침브리핑 본문은 research/.daily/absorbed_YYYYMMDD.jsonl 에 보관한다. 둘 다 텔레그램 0건.
# 중복 방지 날짜는 reporter의 state(state/telegram_morning.json·telegram_audit.json)에 남긴다.
# 어떤 결과도 종료코드를 바꾸지 않는다(별도 스케줄 액션을 만들지 않고 이 5분 루프를 쓴다).
CHECK_HM=$(TZ=Asia/Seoul date '+%H%M' 2>/dev/null) || CHECK_HM="0000"
CHECK_NOW_S=$(date +%s 2>/dev/null || echo 0)
CHECK_REM=$(( 56 - (CHECK_NOW_S - ${CHECK_T0:-$CHECK_NOW_S}) ))
if [ "$CHECK_REM" -ge 5 ]; then
    case "$CHECK_HM" in
        0600|0601|0602|0603|0604)
            timeout "$CHECK_REM" python3 "$CHECK_DIR/../../research/telegram_reporter.py" --audit-pack \
                --state-dir "$CHECK_DIR/state" >/dev/null 2>&1 || true
            ;;
        0830|0831|0832|0833|0834)
            timeout "$CHECK_REM" python3 "$CHECK_DIR/../../research/telegram_reporter.py" --morning \
                --state-dir "$CHECK_DIR/state" >/dev/null 2>&1 || true
            ;;
    esac
fi

# 대시보드 갱신은 📊-업비트-전진검증-채점 액션이 맡는다(2026-11-19 분리, 5분 주기 유지).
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
# 회차 구분 기록(2026-11-26 #17871): 예약지연·수집 단계(realtime|backfill)·수집 종료초·남은 마켓.
# 수집 예산 16초는 그대로 두고, 60초 상한 안에서 남는 시간만 백필로 쓴다.
COLLECT_INFO=$(python3 - "$CHECK_DIR" <<'PY' 2>/dev/null || echo "- - -"
import json, sys
try:
    c = json.load(open(sys.argv[1] + "/state/collector_cursor.json", encoding="utf-8"))
    print(c.get("collect_phase", "-"), c.get("collect_end_s", "-"), c.get("collect_remaining_markets", "-"))
except Exception:
    print("- - -")
PY
)
COLLECT_PHASE=$(echo "$COLLECT_INFO" | cut -d' ' -f1)
COLLECT_END=$(echo "$COLLECT_INFO" | cut -d' ' -f2)
COLLECT_LEFT=$(echo "$COLLECT_INFO" | cut -d' ' -f3)
SCHED_DELAY=$(python3 - "$CHECK_DIR" <<'PY' 2>/dev/null || echo -1
import datetime, json, sys, time
EVERY_S = 300
try:
    m = json.load(open(sys.argv[1] + "/meta.json", encoding="utf-8"))
except Exception:
    print(-1); raise SystemExit
def ep(s):
    try:
        return int(datetime.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp())
    except Exception:
        return 0
nr, st = ep(m.get("next_run_at")), ep(m.get("last_started_run_at"))
now = time.time()
print(int(now - nr) if (nr and st and abs(now - st) <= 150) else -1)
PY
)
printf '%s\t%s\t%ss\tsched_delay=%ss\tcollect=%s@end%ss\tleft=%s\n' \
    "$CHECK_HB_TS" "$CHECK_HB_STATE" "$CHECK_HB_ELAPSED" "$SCHED_DELAY" \
    "$COLLECT_PHASE" "$COLLECT_END" "$COLLECT_LEFT" >> "$CHECK_HB_LOG" 2>/dev/null || true
exit "$CHECK_RC"
