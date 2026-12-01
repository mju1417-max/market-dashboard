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
CANDLE_TIME_BUDGET_SEC = 45.0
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


_API_STATE = {"conn": None}


def _api_get(path):
    """api.upbit.com GET — 연결을 재사용한다(요청마다 TLS 핸드셰이크를 다시 하지 않는다).

    새 연결이면 요청당 실측 0.63초(count=200)/0.39초(count=5)였고, keep-alive 로는
    0.13초였다. 15초 수집 예산 안에서 마켓 수가 그대로 3~5배가 된다.
    실패하면 연결을 버리고 새 연결로 1회만 재시도한다(재시도도 실패하면 예외).
    """
    import http.client
    for attempt in (0, 1):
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
    conn = sqlite3.connect(DB_PATH)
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
    # (UPBIT_S1 / UPBIT_GEN2 / UPBIT_GEN3는 장부가 따로라서 각각 읽어야 진입·정산 봉이 제때 수집된다)
    ft_priority = []
    for ft_name in ("forward_trades.json", "forward_trades_gen2.json",
                    "forward_trades_gen3.json"):
        ft_state = load_json(STATE_DIR / ft_name, {})
        for bucket in ("pending", "open"):
            for item in ft_state.get(bucket, []):
                sym = item.get("symbol")
                if sym and sym in krw and sym not in ft_priority:
                    ft_priority.append(sym)
    for pm in ft_priority[:6]:
        if (time.monotonic() - START_MONO) >= CANDLE_TIME_BUDGET_SEC:
            break
        _req_t0 = time.monotonic()
        try:
            cnt_req, gap_min = candle_count(conn, pm, now_utc)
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
                    priority_fetched += 1
        except Exception:
            pass
        _rem = PACE_SEC - (time.monotonic() - _req_t0)
        if _rem > 0:
            time.sleep(_rem)

    while batch_processed < len(all_markets) and (time.monotonic() - START_MONO) < CANDLE_TIME_BUDGET_SEC:
        m = all_markets[idx]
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
        idx = (idx + 1) % len(all_markets)
        if idx == 0:
            cycles += 1
        _rem = PACE_SEC - (time.monotonic() - _req_t0)
        if _rem > 0:
            time.sleep(_rem)

    conn.commit()
    db_stats = conn.execute("SELECT COUNT(*), COUNT(DISTINCT market) FROM candles_1m").fetchone()
    err_cnt = conn.execute("SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0]
    conn.close()

    save_json(CURSOR_PATH, {
        "next_idx": idx,
        "total_cycles": cycles,
        "last_batch_processed": batch_processed,
        "last_batch_errors": batch_errors,
        "last_priority_fetched": priority_fetched,
        "last_count_avg": round(sum(req_counts) / float(len(req_counts)), 1) if req_counts else 0,
        "last_full_refetch": full_refetch,
        "last_run_at": now.isoformat(),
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
                "count_avg": round(sum(req_counts) / float(len(req_counts)), 1) if req_counts else 0,
                "full_refetch": full_refetch,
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

# Forward paper-trading track (UPBIT_S1): read-only on upbit_1m.db, writes only
# state/forward_trades.json. Skipped when this check already blew its budget and
# never allowed to change the exit code.
CHECK_RC=$?
CHECK_TG_STATE=""
CHECK_ELAPSED=0
if [ -n "$CHECK_T0" ]; then
    CHECK_ELAPSED=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))
fi
if [ "$CHECK_RC" -ne 2 ] && [ "$CHECK_ELAPSED" -lt 38 ]; then
    python3 "$CHECK_DIR/../../research/forward_tracker.py" --track UPBIT_S1 \
        --state-dir "$CHECK_DIR/state" --check-elapsed "$CHECK_ELAPSED" \
        --max-runtime 2.5 >/dev/null 2>&1
fi
CHECK_ELAPSED2=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))
# Forward track 2 (UPBIT_GEN2): '낙폭 되돌림 매수' — 별도 장부(forward_trades_gen2.json).
# 같은 60초 상한을 지키기 위해 check.sh가 이미 느리면 건너뛴다.
if [ "$CHECK_RC" -ne 2 ] && [ "$CHECK_ELAPSED2" -lt 40 ]; then
    python3 "$CHECK_DIR/../../research/forward_tracker.py" --track UPBIT_GEN2 \
        --state-dir "$CHECK_DIR/state" --check-elapsed "$CHECK_ELAPSED2" \
        --max-runtime 2.5 >/dev/null 2>&1
fi
CHECK_ELAPSED3=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))
# Forward track 3 (UPBIT_GEN3): '당일 저점 매수(pos≤0.15 & 60분 −1.5%)' — 별도 장부
# (state/forward_trades_gen3.json). 정확한 정의는 research/strategy_lab_gen3_report.md §3.1
# / research/verify_gen3.py(UP_MR120)와 같고, 구현은 forward_tracker.eval_upbit_gen3.
# 120분 고정청산·종목별 30분 쿨다운·왕복 비용 0.20%.
if [ "$CHECK_RC" -ne 2 ] && [ "$CHECK_ELAPSED3" -lt 42 ]; then
    python3 "$CHECK_DIR/../../research/forward_tracker.py" --track UPBIT_GEN3 \
        --state-dir "$CHECK_DIR/state" --check-elapsed "$CHECK_ELAPSED3" \
        --max-runtime 2.5 >/dev/null 2>&1
fi
CHECK_ELAPSED4=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))

# ── 텔레그램 직송 (사용량 0원 모드, 2026-11-18) ────────────────────────────
# pending_report.json이 있으면 파이썬이 폰으로 직접 보낸다(AI 안 깨움).
#   · daily_due(09~13시 하루 1번 마감 결산)  → reporter가 2를 돌려준다 → exit 0 유지(AI가 앱에서 리뷰)
#   · 그 외(30분 정기·급등·체결)             → 발송 성공 시 pending 삭제 + quiet(exit 1)
#   · 발송 실패(설정·네트워크)                 → pending 유지 → exit 0 폴백(AI가 앱에서 보고)
# 조용한 회차에서는 전진검증 트랙 체결·청산만 새로 생겼을 때 짧게 알린다.
TG_RC=9
if [ -f "$CHECK_DIR/state/pending_report.json" ]; then
    python3 "$CHECK_DIR/../../research/telegram_reporter.py" --market upbit \
        --state-dir "$CHECK_DIR/state" --delete-on-success >/dev/null 2>&1
    TG_RC=$?
elif [ "$CHECK_RC" -eq 1 ]; then
    python3 "$CHECK_DIR/../../research/telegram_reporter.py" --market upbit \
        --events-only --state-dir "$CHECK_DIR/state" >/dev/null 2>&1
    TG_RC=$?
fi
if [ "$CHECK_RC" -eq 0 ] && [ "$TG_RC" -eq 0 ]; then
    CHECK_RC=1
    CHECK_TG_STATE=tg-sent
fi

# 아침 브리핑(08:30~08:34 KST 1회) + 일일 GPT 검수용 현황팩(06:00~06:04 KST 1회).
# 둘 다 중복 방지 날짜를 reporter의 state(state/telegram_morning.json·telegram_audit.json)에 남긴다.
# 어떤 결과도 종료코드를 바꾸지 않는다(별도 스케줄 액션을 만들지 않고 이 5분 루프를 쓴다).
CHECK_HM=$(TZ=Asia/Seoul date '+%H%M' 2>/dev/null) || CHECK_HM="0000"
case "$CHECK_HM" in
    0600|0601|0602|0603|0604)
        python3 "$CHECK_DIR/../../research/telegram_reporter.py" --audit-pack \
            --state-dir "$CHECK_DIR/state" >/dev/null 2>&1 || true
        ;;
    0830|0831|0832|0833|0834)
        python3 "$CHECK_DIR/../../research/telegram_reporter.py" --morning \
            --state-dir "$CHECK_DIR/state" >/dev/null 2>&1 || true
        ;;
esac

# 대시보드 갱신은 텔레그램 판단 뒤 남은 시간에(60초 셸 상한 보호).
CHECK_ELAPSED5=$(( $(date +%s 2>/dev/null || echo 0) - CHECK_T0 ))
if [ "$CHECK_RC" -ne 2 ] && [ "$CHECK_ELAPSED5" -lt 35 ]; then
    timeout 18 python3 "$CHECK_DIR/../../research/push_dashboard_api.py" >/dev/null 2>&1 || true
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
