#!/bin/sh
set -e
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
CHECK_T0=$(date +%s 2>/dev/null)
set +e
# A139 ④ 보완(2026-12-06 장애 지적 반영): 수집 블록의 stderr 를 파일로 남긴다.
#   2026-12-06 18:25~18:35 공백은 check.sh 오류가 아니라 action.md 저장에 따른 **스케줄 재계산**
#   (18:29 회차가 시작되지 않음 — check_fail_count 0) 이었지만, “예외가 quiet 로 삼켜지는” 경로는
#   실제로 막아 둔다: 이 블록은 정상 0 / 실패 2 만 내고, exit 1 은 아래에서 2 로 승격한다.
ERRF="$CHECK_DIR/state/collect_error.log"
: > "$ERRF" 2>/dev/null || true
# ── A166 P0 사전 로드(warm) anchor 러너 — 수집 **중**에 immutable 모델·라이브러리만 메모리에 올린다 ──
#  · A154 캐시·모델로드 최적화 범위(재승인 불필요). 새 상주 데몬·예약·API/호출량·권한 증가 0.
#  · 시장 입력 read/cut 은 batch marker(실제 수집 완료 E) **이후에만** 일어난다 — 코드가 계약 위반을 예외로 막는다.
#  · 사전 로드 준비시간은 원장 레코드의 prewarm_seconds 로 별도 기록된다. nice 로 수집 우선순위를 지킨다.
ANCHOR_PID=""
ANCHOR_WARM=0
if [ -f "$CHECK_DIR/anchor_collect.py" ] && [ ! -f "$CHECK_DIR/state/anchor.off" ]; then
    mkdir -p "$CHECK_DIR/state/anchor" 2>/dev/null || true
    nice -n 12 timeout -k 2 75 python3 "$CHECK_DIR/anchor_collect.py" warm \
        --state-dir "$CHECK_DIR/state" --wait-batch 45 \
        >> "$CHECK_DIR/state/anchor/anchor.log" 2>&1 &
    ANCHOR_PID=$!
    ANCHOR_WARM=1
fi
python3 - 2>>"$ERRF" <<'PY'
import json
import math
import os
import sqlite3
import sys
import time
import subprocess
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


def _api_get(path, timeout=None):
    """api.upbit.com GET — 연결을 재사용한다(요청마다 TLS 핸드셰이크를 다시 하지 않는다).

    새 연결이면 요청당 실측 0.63초(count=200)/0.39초(count=5)였고, keep-alive 로는
    0.13초였다. 15초 수집 예산 안에서 마켓 수가 그대로 3~5배가 된다.
    실패하면 연결을 버리고 새 연결로 1회만 재시도한다(재시도도 실패하면 예외).

    timeout: 이 요청만의 소켓 타임아웃(초). **수집 예산 초과 방지용** — 예산끝에 걸린 요청이
      기본 12초를 쓰면 회차가 35초까지 늘어난다(실측 2026-11-28 16:41 collect_end=35.3s).
    """
    import http.client
    for attempt in (0, 1):
        got_status = None
        try:
            conn = _API_STATE["conn"]
            if conn is None:
                conn = http.client.HTTPSConnection(API_HOST, timeout=timeout or 12)
                _API_STATE["conn"] = conn
            elif timeout:
                try:
                    conn.sock.settimeout(timeout)
                except Exception:
                    pass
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


def fetch_json(url, timeout=None):
    parts = urllib.parse.urlsplit(url)
    if parts.netloc == API_HOST:
        return _api_get(parts.path + (("?" + parts.query) if parts.query else ""), timeout=timeout)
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

    # 후처리 꼬리가 긴 창은 1분봉 수집 예산을 줄인다(60초 상한 + 마이크로 슬롯 보호).
    #   2026-11-28 P100 실측: 06:00 검수팩 21s, 08:30 아침브리핑 **24.5s**(dry-run), 09:00 일일결산 ~10s.
    #   이 창들에서 꼬리가 예산을 먹어 `micro_collect.py` 가 `timeout` 에 잘리면 그 5분 버킷이 통째로
    #   비었다(09:00→09:11 등 660초 공백 46회/232구간). 그래서 ① 수집 예산을 줄이고
    #   ② 백필도 열지 않는다(아래 BACKFILL_UNTIL_SEC = 수집 예산).
    LIMITED_COLLECT = 0.0
    if now.hour == 6 and now.minute < 5:
        _ap = load_json(STATE_DIR / "telegram_audit.json", {})
        if _ap.get("audit_pack_date") != today_str:
            LIMITED_COLLECT = 12.0
    elif now.hour == 8 and 30 <= now.minute < 35:
        _mo = load_json(STATE_DIR / "telegram_morning.json", {})
        if _mo.get("last_sent_date") != today_str:
            LIMITED_COLLECT = 10.0
    elif now.hour == 9 and now.minute < 15:
        # 09:00 일일결산 꼬리(~10초) — 이 창에서 micro(15s)까지 끝나야 TG 가 잘리지 않는다.
        #   TG 가 잘리면 pending 이 남아 exit 0 → **AI 호출(사용량)** 이 열린다.
        _tr = load_json(STATE_DIR / "telegram_reporter.json", {})
        if _tr.get("daily_direct_date") != today_str:
            LIMITED_COLLECT = 16.0
    if LIMITED_COLLECT:
        CANDLE_TIME_BUDGET_SEC = LIMITED_COLLECT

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

    # ── Track 2: 1분봉 **병렬 수집**(2026-11-28 P105 · 지시 #22061) ─────────────────────
    #   종전: 이 블록이 순차로 96개 우선 + 순환 커서를 돌며 종목마다 HTTP 1회 + 종목별 COUNT 집계.
    #         실측 회차 고유 101~119마켓(302마켓 5분 커버 불가), 비우선 재방문 10~70분.
    #   지금: `up_parallel_collect.py` 가 ① 후보/거래대금 우선 ② 신규 봉 가능 종목 ③ LRU 순으로
    #         3워커 병렬 조회(공용 파일 토큰 버킷 7.5rps) + **단일 writer** 로 적재한다.
    #         격리 A/B 실측(2026-11-28): 회차 242마켓(2.1배), 신규 봉 누락 0/361, 429 0.
    #   이 블록은 **작업 목록(Job)만 만들고** 모듈을 부르며, 모듈이 돌려준 요약으로 커서를 쓴다.
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    all_markets = sorted(krw.keys())
    cursor_state = load_json(CURSOR_PATH, {"next_idx": 0, "total_cycles": 0})
    idx = int(cursor_state.get("next_idx", 0)) % max(1, len(all_markets))
    cycles = int(cursor_state.get("total_cycles", 0) or 0)

    # ① 추적 중인 후보 — 전진검증 장부(채점 액션 소유) + Shadow 후보(최근 24시간 신호·미성숙)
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
    _shadow_specs = [
        ("🔬-gen3-a-b-눌림제거-shadow", "gen3_ab_shadow.json", "rows", "signal_epoch"),
        ("🔬-gen3-2x2-할인15-보유24h-shadow", "gen3_2x2_shadow.json", "obs", "signal_epoch"),
        ("🔬-p91-up-상승지속-shadow", "p91_up_shadow.json", "rows", "signal_epoch"),
    ]
    _cut = time.time() - 86400
    for _dir, _file, _key, _tskey in _shadow_specs:
        _st = load_json(Path(os.path.abspath(os.path.join("..", _dir, "state", _file))), {})
        for _row in (_st.get(_key) or []):
            try:
                if float(_row.get(_tskey) or 0) < _cut:
                    continue
            except (TypeError, ValueError):
                continue
            _sym = _row.get("market")
            if _sym and _sym in krw and _sym not in ft_priority:
                ft_priority.append(_sym)

    # ② 거래대금 상위 24 + ③ 후보 → 우선 목록(상한 96). **상위 24는 후보가 아무리 많아도 빠지지 않는다**
    #    (2026-11-28 P100 사고: 후보가 상한을 채우면 거래대금 상위가 한 자리도 못 들어갔다).
    _stable = ("KRW-USDT", "KRW-USDC")
    ft_list = [m for m in ft_priority if m in krw and m not in _stable]
    vol_list = [t["market"] for t in sorted(tickers,
                                            key=lambda x: x.get("acc_trade_price_24h", 0.0) or 0.0,
                                            reverse=True)
                if t["market"] in krw and t["market"] not in _stable]
    n_ft_prio = len(ft_list)
    prio = []
    for m in ft_list[:72]:
        if m not in prio:
            prio.append(m)
    for m in vol_list[:24]:
        if m not in prio:
            prio.append(m)
    for m in ft_list[72:] + vol_list[24:]:
        if len(prio) >= 96:
            break
        if m not in prio:
            prio.append(m)
    prio = prio[:96]
    priority_targets = len(prio)

    # ④ 작업 JSON — 모듈이 이 파일 하나로 조회 계획을 세운다.
    _job = {
        "generated_at": now.isoformat(timespec="seconds"),
        "now_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%S"),
        "current_minute_utc": current_minute_utc,
        "markets": all_markets,
        "priority": prio,
        "ft": [m for m in ft_list],
        "volume_floor": vol_list[:24],
        "volume_rank": {m: i for i, m in enumerate(vol_list)},
        "trade_ts": {t["market"]: int(t.get("trade_timestamp") or 0) for t in tickers
                     if t["market"] in krw},
    }
    save_json(STATE_DIR / "collect_job.json", _job)

    # ── 병렬 수집 호출(단계 적용값) ────────────────────────────────────────────────
    #   UP_COLLECT_* 는 **단계적 적용**의 손잡이다. 1단계(지금): 3워커·8.0rps·16→29초.
    #     · 8.0rps: 업비트 캔들 한도 실측 8회/초(9rps 는 429 폭발, 8.0·7.5 는 0).
    #     · 29초: 회차 접두(시세 조회·포트폴리오 ~5.5초) + 수집 29 + micro 15~17 + 꼬리 1초 = 51~53초.
    #       (32초로 두면 접두까지 38초가 되어 micro 허용이 15초로 떨어져 **매번 호가만** 받게 됐다 — 실측 18:33)
    #   2단계 후보: 8.0rps·16→36초(회차 288마켓, micro 는 호가만). 1단계 실측을 본 뒤 별도로.
    UP_COLLECT_WORKERS = 3
    UP_COLLECT_RPS = 8.0
    UP_COLLECT_MAX_SEC = 26.0
    if LIMITED_COLLECT:
        UP_COLLECT_MAX_SEC = CANDLE_TIME_BUDGET_SEC      # 제한 창은 연장 없이 그 예산까지만
    # 직전 회차 꼬리가 길었던 날(집계·보고·복제 18초 초과)은 연장을 줄여 60초 상한을 지킨다.
    _tail_prev = None
    try:
        _le = float(cursor_state.get("last_elapsed_s") or 0)
        _lc = float(cursor_state.get("last_collect_end_s") or 0)
        if _le > 0 and _lc > 0:
            _tail_prev = round(_le - _lc, 1)
            if _tail_prev > 18.0:
                UP_COLLECT_MAX_SEC = min(UP_COLLECT_MAX_SEC, CANDLE_TIME_BUDGET_SEC + 10.0)
    except Exception:
        _tail_prev = None
    _skip_backfill = int(bool(LIMITED_COLLECT))
    _rate_file = os.environ.get("UP_CANDLE_BUCKET", "/tmp/.upbit_candle_bucket")
    _t_collect = time.monotonic()
    collect_summary = {}
    try:
        _cmd = [sys.executable, str(Path("up_parallel_collect.py")),
                "--state-dir", str(STATE_DIR), "--job", str(STATE_DIR / "collect_job.json"),
                "--workers", str(UP_COLLECT_WORKERS), "--rps", str(UP_COLLECT_RPS),
                "--budget-s", "%.1f" % CANDLE_TIME_BUDGET_SEC,
                "--max-s", "%.1f" % UP_COLLECT_MAX_SEC,
                "--rate-file", _rate_file, "--quiet"]
        # 모듈 내부 마감은 max_s 지만 **진행 중 요청 회수(≤4초)·flush·집계**가 뒤에 붙는다.
        #   실측 최대 35.0초(max_s 29) → 여유 12초. 6초로 두면 요약을 통째로 잃는다(수집은 이미 커밋됨).
        _p = subprocess.run(_cmd, capture_output=True, text=True,
                            timeout=UP_COLLECT_MAX_SEC + 12.0)
        _lines = [l for l in (_p.stdout or "").strip().splitlines() if l.strip()]
        collect_summary = json.loads(_lines[-1]) if _lines else {}
    except Exception as _ce:
        collect_summary = {"ok": False, "error": "%s:%s" % (type(_ce).__name__, str(_ce)[:120])}
    collect_ok = bool(collect_summary.get("ok"))
    COLLECT = {"phase": collect_summary.get("phase") or "parallel",
               "end": float(UP_COLLECT_MAX_SEC), "end_s": round(time.monotonic() - _t_collect, 1),
               "failed": 0 if collect_ok else 1}

    # 모듈 요약 → 이하 코드가 쓰는 변수(이름은 종전과 같게 유지)
    _att = int(collect_summary.get("attempted") or 0)
    batch_processed = _att
    batch_errors = int(collect_summary.get("errors") or 0) + (0 if collect_ok else 1)
    fetched_now = set(all_markets) - set(collect_summary.get("missing_markets") or [])
    skipped_dup = 0
    walked = _att
    req_counts = [float(collect_summary.get("count_avg") or 0)] * max(1, _att)
    full_refetch = int(collect_summary.get("full_refetch") or 0)
    priority_fetched = int(collect_summary.get("priority_attempted") or 0)
    _db = collect_summary.get("db") or {}
    db_stats = (int(_db.get("candles_1m") or 0), int(_db.get("symbols") or 0))
    err_cnt = int(_db.get("errors") or 0)
    _m = collect_summary

    save_json(CURSOR_PATH, {
        "next_idx": idx,
        "total_cycles": cycles,
        "last_batch_processed": batch_processed,
        "last_batch_errors": batch_errors,
        "last_unique_fetched": _att,
        "last_dedup_skipped": skipped_dup,
        "last_walked": walked,
        "last_missing_markets": (collect_summary.get("missing_markets") or [])[:400],
        "last_api_candle_requests": int(collect_summary.get("api_requests") or 0),
        "last_api_requests": int(collect_summary.get("api_requests") or 0),
        "last_http_status_counts": collect_summary.get("http_status_counts") or {},
        "last_http_429_count": int(collect_summary.get("http_429") or 0),
        "last_net_errors": int(collect_summary.get("net_errors") or 0),
        "http_429_total": int(cursor_state.get("http_429_total", 0)) + int(_m.get("http_429") or 0),
        "http_requests_total": int(cursor_state.get("http_requests_total", 0)) + int(_m.get("api_requests") or 0),
        "http_status_total": _merge_counts(cursor_state.get("http_status_total"),
                                           _m.get("http_status_counts") or {}),
        "last_priority_fetched": priority_fetched,
        "last_priority_targets": priority_targets,
        "last_priority_ft": n_ft_prio,
        "last_count_avg": float(_m.get("count_avg") or 0),
        "last_full_refetch": full_refetch,
        "last_run_at": now.isoformat(),
        # P105 병렬 수집 실측(04시 보고·비교 지표의 원천)
        "collect_mode": "parallel",
        "collect_ok": int(collect_ok),
        "collect_workers": UP_COLLECT_WORKERS,
        "collect_rps": UP_COLLECT_RPS,
        "collect_rate_scope": _m.get("rate_scope"),
        "collect_phase": COLLECT["phase"],
        "collect_end_s": COLLECT["end_s"],
        "last_collect_end_s": COLLECT["end_s"],
        "collect_budget_s": COLLECT["end"],
        "collect_skip_backfill": _skip_backfill,
        "collect_needed_n": int(_m.get("needed_n") or 0),
        "collect_needed_attempted": int(_m.get("needed_attempted") or 0),
        "collect_ok_with_bars": int(_m.get("ok_with_bars") or 0),
        "collect_ok_no_bar": int(_m.get("ok_no_bar") or 0),
        "collect_new_bar_markets": int(_m.get("ok_with_new_bars") or 0),
        "collect_rows_new": int(_m.get("rows_new") or 0),
        "collect_receipts_new": int(_m.get("receipts_new") or 0),
        "collect_dup_ignored": int(_m.get("rows_dup_ignored") or 0),
        "collect_lag_p50_s": _m.get("receipt_lag_p50_s"),
        "collect_lag_p90_s": _m.get("receipt_lag_p90_s"),
        "collect_revisit_p50_s": _m.get("revisit_p50_s"),
        "collect_revisit_p90_s": _m.get("revisit_p90_s"),
        "collect_revisit_max_s": _m.get("revisit_max_s"),
        "collect_not_visited": int(_m.get("not_visited") or 0),
        "collect_order_plan": _m.get("order_plan") or {},
        "collect_avg_req_s": _m.get("avg_req_s"),
        "collect_error": _m.get("error"),
        "tail_est_s": _tail_prev,
        "block_elapsed_s": round(time.monotonic() - START_MONO, 1),
        "last_elapsed_s": round(time.monotonic() - START_MONO, 1),
        "collect_remaining_markets": int(_m.get("not_visited") or 0),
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

except Exception as error:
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
_now() { date +%s 2>/dev/null || echo 0; }
_elapsed() { echo $(( $(_now) - ${CHECK_T0:-$(_now)} )); }
if [ -n "$CHECK_T0" ]; then
    CHECK_ELAPSED=$(( $(_now) - CHECK_T0 ))
fi
PH_COLLECT=$CHECK_ELAPSED
# ── 수집 블록 종료코드 계약(2026-12-06 보완) ──────────────────────────────────────
#   정상 수집(pending 생성=0, pending 없음 quiet=1), 예외=2.
#   stderr($ERRF)에 실제 오류가 남았는데 종료코드가 1이면 인터프리터/파싱 오류로 보고 2로 승격한다.
if [ -s "$ERRF" ]; then
    cat "$ERRF" >&2 2>/dev/null || true
    if [ "$CHECK_RC" -eq 1 ]; then
        echo "collector block exited 1 with stderr — state/collect_error.log 확인" >&2
        CHECK_RC=2
    fi
fi

# ── A158(1) 수집 완료 콜백 → 비차단 연구용 anchor 러너 (2026-12-06 승인) ──────────────
#  수집기가 방금 남긴 불변 batch marker(state/batches/<batch_id>.json)를 읽어, 수집 완료+30초
#  기한 안에서 연구용 동결 1건을 만든다. fixed-D 5분 러너(🔁-engine_v2)와 원장·계보가 분리된다.
#  · **백그라운드** — 이 회차의 임계 경로(60초 상한)에 영향 0. 결과는 state/anchor/ 에만 남는다.
#  · 알림·추천·실거래·승격 0, 새 API 0, DB mode=ro. 예외가 이 스크립트로 전파되지 않는다.
if [ -f "$CHECK_DIR/anchor_collect.py" ] && [ ! -f "$CHECK_DIR/state/anchor.off" ]; then
    mkdir -p "$CHECK_DIR/state/anchor" 2>/dev/null || true
    if [ "${ANCHOR_WARM:-0}" = "1" ] && [ -n "${ANCHOR_PID:-}" ] && kill -0 "$ANCHOR_PID" 2>/dev/null; then
        # A166: 사전 로드 러너가 이번 회차를 처리 중 → 콜드 러너 중복 기동 금지
        #   (중복 동결은 원장 lease + batch done 재확인으로 이중 차단)
        :
    else
        timeout -k 2 34 python3 "$CHECK_DIR/anchor_collect.py" run --state-dir "$CHECK_DIR/state" \
            >> "$CHECK_DIR/state/anchor/anchor.log" 2>&1 &
        ANCHOR_PID=$!
        ANCHOR_WARM=0
    fi
else
    ANCHOR_PID=""
fi

# ── A139 ④ 수집 완료 즉시 판정(callback) — 2026-12-06 정욱님 직접 승인 ─────────────────
#  왜 여기인가: 예약 회차(🚀 실시간 추천 발송 연결)는 5분에 한 번만 DB 를 읽어서, 봉이 수집된 뒤
#   다음 회차까지 평균 4분을 기다렸다(BSV 260초). 1분봉 수집을 마친 **직후** 같은 판정을 한 번
#   더 돌려 그 대기를 없앤다(판정·문구·중복·한도·발송 잠금 규칙은 정규 회차와 동일한 코드).
#  · 이 샌드박스는 자기 state/ 밖이 읽기 전용이다 → 콜백 원장은 state/surge_callback.db,
#    상태·로그는 state/surge_callback_state.json · surge_callback.log 에만 쓴다.
#  · 정규 회차와의 동시 발송은 state/surge_callback.lock(flock) 하나로 직렬화한다 — 정규 회차는
#    이 파일을 읽기 전용으로 열어 같은 잠금을 잡는다. 잠금이 잡혀 있으면 어느 쪽이든 이번 차례를
#    건너뛰고, 다음 차례(정규 회차 5분)가 그대로 처리한다(중복 발송 0).
#  · 이 회차의 임계 경로를 늘리지 않도록 **백그라운드**로 띄우고, 꼬리에서 짧게만 기다린다.
#  · 어떤 결과도 이 check.sh 의 종료코드를 바꾸지 않는다.
SURGE_CB_PID=""
if [ -f <WORKSPACE>/research/rec_surge_alert.py ] && [ ! -f "$CHECK_DIR/state/surge_callback.off" ]; then
    REC_WORK_DIR="$CHECK_DIR/state" \
    REC_LIVE_DB="$CHECK_DIR/state/surge_callback.db" \
    REC_SURGE_CALLBACK_DB="$CHECK_DIR/state/surge_callback.db" \
    REC_SURGE_CALLBACK_LOCK="$CHECK_DIR/state/surge_callback.lock" \
    REC_SURGE_MAIN_DB="<WORKSPACE>/scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db" \
    REC_SURGE_ALERT_PATH="<WORKSPACE>/research/.p84_track_b/rec_surge_alert.json" \
    timeout -k 2 14 python3 <WORKSPACE>/research/rec_surge_alert.py --callback \
        >> "$CHECK_DIR/state/surge_callback.stderr.log" 2>&1 &
    SURGE_CB_PID=$!
fi

# ── 업비트 마이크로구조(양방향 호가·잔량 + 체결강도) 5분 스냅숏 ─────────────────────
#  2026-11-27 P99 파일럿 승인안(research/reports/p99_up_micro_pilot_20261127.md §5)의 운영 연결.
#   · **Python 단독 실행**(AI 호출 0): 호가 전종목 `/v1/orderbook` 1회 + 체결강도
#     `/v1/trades/ticks count=200` 당일 거래대금 상위 100종목(8rps·6동시). 실측 13.8~15.6초,
#     호가·잔량만 받으면 1.5초.
#   · 저장은 이 액션 state/upbit_micro.db **별도 파일**(upbit_1m.db 와 분리 → 락 경합 0,
#     5분 1행·30일 보관).
#   · **2026-11-28 P100 — 왜 꼬리에서 여기(수집 직후)로 옮겼나**:
#     종전에는 알림·보고를 모두 끝낸 뒤 남은 시간에만 돌렸는데, 06:00 검수팩(21s)·08:30 아침(24.5s)·
#     09:00 일일결산(~10s)·정기 다이제스트 회차는 꼬리가 micro 슬롯을 먹었다. 그러면 `timeout` 이
#     회차를 끊고 호가 행이 아예 남지 않아 **그 5분 버킷이 통째로 비었다**(실측 46/232 구간 >330초,
#     09:00→09:11·08:25→08:36 각 660초). 수집 직후로 옮기면 micro 시작 경과가 22~29초로 고정된다
#     (종전 micro 시작 전 경과 p50 26.7·p90 29.9·max 35.2초).
#   · 예산: 50초 − 지금 경과(최대 18초 슬롯). 17초 이상이면 호가+체결, 5~16초면 **호가·잔량만**
#     (`--skip-ticks`), 5초 미만이면 건너뛴다. micro_collect.py 는 호가를 받자마자 커밋하므로
#     어떤 경우에도 그 버킷의 양방향 잔량은 남는다. 60초 상한은 절대 넘기지 않는다.
#   · 어떤 결과도 이 check.sh 의 종료코드를 바꾸지 않는다(모든 분기에서 마지막에 || true).
MICRO_INFO="skip"
# [P105 2026-11-28] 기준을 50 → 54초로 4초 늘렸다. 병렬 수집은 우선+LRU 로 32초까지 쓰므로
#   수집 직후 경과가 34~36초인데, 50 기준이면 허용이 14~16초로 떨어져 **매 회차 호가만** 받게 된다
#   (P99/P100 체결강도가 끊긴다 — 18:33 회차 실측 tk0/100). 54 기준이면 35초에서도 19초가 남아
#   호가+체결(15~16초)을 유지하고, 총 소요는 35 + 17 + 복제/TG ≈ 53초로 60초 상한에 7초 여유다.
MICRO_ALLOW=$(( 54 - PH_COLLECT ))
if [ -f "$CHECK_DIR/state/pending_report.json" ]; then
    MICRO_ALLOW=$(( 48 - PH_COLLECT ))
fi
if [ "$MICRO_ALLOW" -gt 18 ]; then MICRO_ALLOW=18; fi
if [ "$MICRO_ALLOW" -ge 15 ]; then MICRO_MODE="full"; elif [ "$MICRO_ALLOW" -ge 5 ]; then MICRO_MODE="quote"; else MICRO_MODE="none"; fi
# 꼬리가 긴 창(06:00 검수팩·08:30 아침)은 **호가·잔량만** 받는다 — 그 두 창은 꼬리가 21~25초라
# 체결 13초까지 쓰면 보고가 잘린다(실측: 아침 24.46초). 호가는 1.5초라 어느 창에서도 남는다.
case "$(TZ=Asia/Seoul date '+%H%M' 2>/dev/null)" in
    0600|0601|0602|0603|0604|0830|0831|0832|0833|0834)
        if [ "$MICRO_MODE" = "full" ]; then MICRO_MODE="quote"; fi ;;
esac
if [ "$MICRO_MODE" != "none" ]; then
    MICRO_BUDGET=$(( MICRO_ALLOW - 3 ))
    if [ "$MICRO_BUDGET" -lt 2 ]; then MICRO_BUDGET=2; fi
    if [ "$MICRO_MODE" = "quote" ]; then
        MICRO_JSON=$(timeout -k 2 "$MICRO_ALLOW" python3 "$CHECK_DIR/micro_collect.py" \
            --state-dir "$CHECK_DIR/state" --budget-s "$MICRO_BUDGET" --skip-ticks --quiet 2>/dev/null) || true
    else
        MICRO_JSON=$(timeout -k 2 "$MICRO_ALLOW" python3 "$CHECK_DIR/micro_collect.py" \
            --state-dir "$CHECK_DIR/state" --budget-s "$MICRO_BUDGET" --quiet 2>/dev/null) || true
    fi
    MICRO_INFO=$(printf '%s' "$MICRO_JSON" | python3 -c 'import sys,json
raw=sys.stdin.read().strip() or "{}"
try:
    j=json.loads(raw)
except Exception:
    print("parse-fail"); raise SystemExit(0)
if not j.get("ok"):
    print("fail:%s" % ((",".join(j.get("errors") or []) or j.get("error") or "-")[:60]))
    raise SystemExit(0)
if j.get("skipped"):
    print("%s" % j.get("skipped"))
    raise SystemExit(0)
print("ob%s/tk%s/%s/%ss%s%s%s" % (j.get("n_ob"), j.get("n_tick_ok"), j.get("targets"),
      j.get("elapsed_s"), "!budget" if j.get("budget_hit") else "",
      ("!fail%s" % j.get("n_tick_fail")) if j.get("n_tick_fail") else "",
      "!quotes" if j.get("stage") == "quote" else ""))' 2>/dev/null) || true
    if [ -z "$MICRO_INFO" ]; then MICRO_INFO="no-out"; fi
fi
PH_MICRO=$(_elapsed)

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
if [ "$(_elapsed)" -lt 52 ]; then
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
PH_REPLICA=$(_elapsed)
# 로그 무한 증가 방지 — 매시 00분 회차에 500줄로 줄인다.
if [ "$(TZ=Asia/Seoul date '+%M' 2>/dev/null)" = "00" ]; then
    tail -n 500 "$REPLICA_LOG" > "$REPLICA_LOG.tmp" 2>/dev/null \
        && mv "$REPLICA_LOG.tmp" "$REPLICA_LOG" 2>/dev/null || rm -f "$REPLICA_LOG.tmp" 2>/dev/null
fi

# ── 텔레그램 직송 (사용량 0원 모드, 2026-11-18) ────────────────────────────
# pending_report.json이 있으면 파이썬이 폰으로 직접 보낸다(AI 안 깨움).
#   · daily_due(09~13시 하루 1번 마감 결산)  → 83차 7-1: **텔레그램 발송 없이 04:00 종합 보고로 통합**
#                                          (본문은 research/.daily/absorbed_YYYYMMDD.jsonl 보관)
#   · 30분 정기(급등 6건 미만·체결이벤트 없음) → 92차 #19791: 텔레그램 미발송,
#                                          본문을 absorbed_YYYYMMDD.jsonl(kind=periodic_digest)에 기록 후
#                                          pending 삭제 + quiet(exit 1). 보관 실패 시에만 pending 유지(exit 0 폴백)
#   · 급등 속보(6건 이상)·체결·청산 이벤트 → 발송 성공 시 pending 삭제 + quiet(exit 1)
#   · 발송 실패(설정·네트워크)                 → pending 유지 → exit 0 폴백(AI가 앱에서 보고)
# 전진검증 체결·청산 속보는 📊-업비트-전진검증-채점 액션이 따로 보낸다(여기서는 다루지 않는다).
TG_RC=9
if [ -f "$CHECK_DIR/state/pending_report.json" ]; then
    # 60초 상한 보호: 남은 시간을 상한으로 준다(정상 꼬리 0.3~10초, micro 뒤 35~50초 시작).
    #   하한은 3초 — 8초로 두면 수집·마이크로가 길어졌을 때 60초를 넘길 수 있다(최악 55+8=63).
    TG_LIM=$(( 55 - $(_elapsed) ))
    if [ "$TG_LIM" -lt 3 ]; then TG_LIM=3; fi
    timeout "$TG_LIM" python3 "$CHECK_DIR/../../research/telegram_reporter.py" --market upbit \
        --state-dir "$CHECK_DIR/state" --daily-direct --delete-on-success >/dev/null 2>&1
    TG_RC=$?
fi
if [ "$CHECK_RC" -eq 0 ] && { [ "$TG_RC" -eq 0 ] || [ ! -f "$CHECK_DIR/state/pending_report.json" ]; }; then
    CHECK_RC=1
    # 0=발송 성공 · 7=정기분을 내부 원장에 보관하고 pending 해소(텔레그램 0건, #19791)
    if [ "$TG_RC" -eq 7 ]; then CHECK_TG_STATE=internal; else CHECK_TG_STATE=tg-sent; fi
fi
PH_TG=$(_elapsed)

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
PH_ALERT=$(_elapsed)

# ── 업비트 마이크로구조(호가 불균형·체결강도) 5분 스냅숏 ────────────────────────
#  2026-11-28 P100: 이 블록은 **수집 직후**로 옮겼다(위쪽 `PH_COLLECT` 뒤). 종전에는 맨 끝이었고
#  꼬리가 길어지면 micro 가 timeout 으로 잘려 그 5분 버킷이 비었다. 여기서는 돌지 않는다.

# 대시보드 갱신은 📊-업비트-전진검증-채점 액션이 맡는다(2026-11-19 분리, 5분 주기 유지).
# A139 ④ callback 종료 대기 — 백그라운드 프로세스가 남은 예산 안에서만 짧게 끝나기를 기다린다.
#   실측 기대 2~5초(예산 6초+조회 1회). 아직 돌고 있으면 그대로 두고 하트비트에 상태만 적는다.
if [ -n "${SURGE_CB_PID:-}" ]; then
    CB_I=0
    while kill -0 "$SURGE_CB_PID" 2>/dev/null && [ "$CB_I" -lt 15 ]; do
        sleep 0.2 2>/dev/null || true
        CB_I=$((CB_I + 1))
    done
fi
SURGE_CB_INFO=$(python3 -c 'import json,sys
try:
    j = json.load(open(sys.argv[1] + "/state/surge_callback_state.json", encoding="utf-8"))
    lock = str(j.get("lock") or "")
    print("%s/sent%s/%sms%s" % (j.get("result"), j.get("sent"), j.get("elapsed_ms"),
                                "!busy" if lock.startswith("busy") else ""))
except Exception:
    print("none")' "$CHECK_DIR" 2>/dev/null) || SURGE_CB_INFO="none"
if [ -z "$SURGE_CB_INFO" ]; then SURGE_CB_INFO="none"; fi
# 무과금 하트비트: 조용한 회차까지 시각·상태(fired|quiet|rc=N)·소요초·micro=를 1줄 append.
# AI 호출 0. 이 블록은 어떤 경우에도 종료코드를 바꾸지 않는다(마지막 `|| true`).
CHECK_HB_STATE=quiet
if [ "$CHECK_RC" -eq 0 ]; then CHECK_HB_STATE=fired; fi
if [ "$CHECK_RC" -gt 1 ]; then CHECK_HB_STATE="rc=$CHECK_RC"; fi
if [ "$CHECK_TG_STATE" = "tg-sent" ]; then CHECK_HB_STATE=tg-sent; fi
if [ "$CHECK_TG_STATE" = "internal" ]; then CHECK_HB_STATE=internal; fi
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
# 2026-11-28 P105 점검: **명령 치환 안의 히어독**(`$(python3 - <<'PY' ... )`)은 이 샌드박스의
#   sh 에서 간헐적으로 `Syntax error: "||" unexpected` 로 죽었다(19:02:32 실운영 1회, 같은 파일이
#   그 전후 회차에는 정상 — 파일 읽기와 파싱이 겹칠 때 재현). 치환 안에서는 히어독을 쓰지 않고
#   `python3 -c` 로 바꾼다(동작·출력 동일).
COLLECT_INFO=$(python3 -c 'import json,sys
try:
    c = json.load(open(sys.argv[1] + "/state/collector_cursor.json", encoding="utf-8"))
    print(c.get("collect_phase", "-"), c.get("collect_end_s", "-"), c.get("collect_remaining_markets", "-"))
except Exception:
    print("- - -")' "$CHECK_DIR" 2>/dev/null) || COLLECT_INFO="- - -"
COLLECT_PHASE=$(echo "$COLLECT_INFO" | cut -d' ' -f1)
COLLECT_END=$(echo "$COLLECT_INFO" | cut -d' ' -f2)
COLLECT_LEFT=$(echo "$COLLECT_INFO" | cut -d' ' -f3)
SCHED_DELAY=$(python3 -c 'import datetime, json, sys, time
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
print(int(now - nr) if (nr and st and abs(now - st) <= 150) else -1)' "$CHECK_DIR" 2>/dev/null) || SCHED_DELAY=-1
printf '%s\t%s\t%ss\tsched_delay=%ss\tcollect=%s@end%ss\tleft=%s\tmicro=%s\tph=c%s/m%s/r%s/g%s/a%s\tcb=%s\n' \
    "$CHECK_HB_TS" "$CHECK_HB_STATE" "$CHECK_HB_ELAPSED" "$SCHED_DELAY" \
    "$COLLECT_PHASE" "$COLLECT_END" "$COLLECT_LEFT" "$MICRO_INFO" \
    "${PH_COLLECT:-0}" "${PH_MICRO:-0}" "${PH_REPLICA:-0}" "${PH_TG:-0}" "${PH_ALERT:-0}" \
    "$SURGE_CB_INFO" >> "$CHECK_HB_LOG" 2>/dev/null || true
# A158(1): 백그라운드 anchor 가 스크립트 종료와 함께 끊기지 않도록 **남은 시간 안에서** 기다린다.
#   상한 58초 − 현재 경과, 최대 6초(2초 간격 3회). 마이크로 수집과 병행하므로 보통 이미 끝나 있다.
if [ -n "${ANCHOR_PID:-}" ] && kill -0 "$ANCHOR_PID" 2>/dev/null; then
    _rem=$(( 58 - ${CHECK_HB_ELAPSED:-0} ))
    if [ "$_rem" -gt 6 ]; then _rem=6; fi
    if [ "$_rem" -lt 0 ]; then _rem=0; fi
    _aw=0
    while [ "$_aw" -lt "$_rem" ] && kill -0 "$ANCHOR_PID" 2>/dev/null; do
        sleep 2
        _aw=$((_aw+2))
    done
    # A166: warm 러너가 남은 시간 안에 동결을 끝내지 못하면 콜드 경로로 안전 폴백(손실 방지).
    #   지각하면 SEAL_LATE 로 정직하게 남는다(가짜 정시 없음).
    if [ "${ANCHOR_WARM:-0}" = "1" ] && kill -0 "$ANCHOR_PID" 2>/dev/null; then
        timeout -k 2 34 python3 "$CHECK_DIR/anchor_collect.py" run --state-dir "$CHECK_DIR/state" \
            >> "$CHECK_DIR/state/anchor/anchor.log" 2>&1 &
    fi
fi

exit "$CHECK_RC"
