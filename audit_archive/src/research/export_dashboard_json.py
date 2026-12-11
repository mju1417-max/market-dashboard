#!/usr/bin/env python3
"""Public dashboard snapshot exporter.

Reads the three market pipelines (Upbit / KR / US) READ-ONLY and writes a
public-safe `status.json` for the GitHub Pages dashboard.

Privacy contract
  * Only market metrics, candle counts, forward paper-trading stats and
    recent public surges go into the output.
  * No personal information, no account identifiers, no absolute or
    internal workspace paths, no watch/unrelated state files.

Sources (opened with sqlite `mode=ro` and plain reads; nothing is written
back to them):
  <state_dir>/upbit_1m.db | kr_1m.db | us_1m.db
  <state_dir>/surge_patterns.json
  <state_dir>/forward_trades.json
  <state_dir>/forward_trades_gen16.json   (US generation-16 track)
  <state_dir>/collector_cursor.json

Usage:
  python3 research/export_dashboard_json.py                 # writes dashboard-repo/data/status.json
  python3 research/export_dashboard_json.py --out /tmp/status.json --pretty
"""

import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WORKSPACE = Path(__file__).resolve().parent.parent

# pipeline key -> (state dir, human label, market name in Korean)
PIPELINES = {
    "upbit": {
        "state": "scheduled-actions/📈-업비트-모의투자-분석/state",
        "db": "upbit_1m.db",
        "sym_col": "market",
        "label": "업비트 (KRW)",
        "short": "UPBIT",
        "extra_forward": ["forward_trades_gen2.json", "forward_trades_gen3.json",
                          "forward_trades_zvol.json"],
        # 2026-11-19 분리: 전진검증 장부는 채점 액션이 소유한다(수집 액션 state에는 없다).
        "forward_states": ["scheduled-actions/📊-업비트-전진검증-채점/state"],
    },
    "kr": {
        "state": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state",
        "db": "kr_1m.db",
        "sym_col": "symbol",
        "label": "한국주식 (KOSPI·KOSDAQ)",
        "short": "KR",
        "extra_forward": ["forward_trades_kr_s16.json", "forward_trades_kr_vcp.json"],
    },
    "us": {
        "state": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state",
        "db": "us_1m.db",
        "sym_col": "symbol",
        "label": "미국주식",
        "short": "US",
        "extra_forward": ["forward_trades_gen16.json", "forward_trades_wave.json"],
    },
}

# 2026-11-19 3순위: UPBIT_S1·KR_S3·US_S3는 폐기(state/archive/ 보관) → 대시보드에서 제외하고
# UP_ZVOL_GATE·US_WAVE_RANK(신규 Shadow)를 넣는다.
TRACK_LABELS = {
    "UP_ZVOL_GATE": ("업비트 거래대금 Z 게이트", "upbit"),
    "UPBIT_GEN2": ("업비트 2세대 GEN2", "upbit"),
    "UPBIT_GEN3": ("업비트 3세대 GEN3 (Shadow)", "upbit"),
    "KR_S16": ("한국주식 S16 20일 스윙", "kr"),
    "KR_VCP": ("한국주식 VCP 돌파", "kr"),
    "US_WAVE_RANK": ("미국 ACCEL×파형 랭크", "us"),
    "US_GEN16": ("미국주식 2세대 GEN16", "us"),
}

# pending이 비어 있을 때 카드의 전략 태그를 정하는 기본값 (트랙별 실제 전략)
TRACK_STRATEGY = {
    "UP_ZVOL_GATE": "ZVOL",
    "UPBIT_GEN2": "GEN2",
    "UPBIT_GEN3": "GEN3",
    "KR_S16": "S16",
    "KR_VCP": "VCP",
    "US_WAVE_RANK": "WAVE",
    "US_GEN16": "GEN16",
}

SURGE_MAJOR_PCT = 5.0   # "+5% 이상" 급격 상승 건수 기준
RECENT_SURGE_LIMIT = 12
RECENT_TRADE_LIMIT = 4
MAX_OPEN_DETAIL = 5


def now_kst():
    return datetime.now(KST)


def read_json(path):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return None


def read_forward_json(path, tries=3, delay=0.15):
    """전진 장부를 읽는다 → (doc|None, source).

    2026-11-30 18:13 회차에서 공유 state 마운트의 GEN3 장부가 잠짐 않 보이면서
    공개 `forward_tracks` 에서 트랙이 **통째로 사라졌다**(다른 트랙은 정상). 그때 읽기는
    실패를 조용한 None 으로 돌렸고, 발행기는 그 트랙을 빠뜨렸다.
    지금은 ① 몇 번 재시도하고 ② 그래도 안 보이면 `.lastgood`(직전 정상본)을 쓰고
    ③ source 를 돌려줘 게시문에 표시한다 — 공개 장부가 0건이나 결측으로 왜곡되지 않게.
    """
    last = None
    for i in range(max(1, int(tries))):
        doc = read_json(path)
        if isinstance(doc, dict) and doc.get("track"):
            return doc, "state"
        last = doc
        if i + 1 < tries:
            time.sleep(delay)
    p = Path(path)
    try:
        alt = p.with_name(p.stem + ".lastgood.json")
        doc = read_json(alt)
        if isinstance(doc, dict) and doc.get("track"):
            return doc, "lastgood(직전 정상본)"
    except Exception:
        pass
    return None, None


def iso_short(value):
    """Trim fractional seconds so the page shows a clean timestamp."""
    if not value or not isinstance(value, str):
        return None
    return value[:19]


def _reader_path(db_path):
    """30차 P0-B: 수집기가 게시한 완성된 복제본이 신선하면 그것을 읽는다(원본 WAL 잠금 회피)."""
    try:
        import wal_replica
        p, _info = wal_replica.resolve_reader(db_path, max_age_s=1800)
        return p
    except Exception:
        return db_path


# ── 2026-11-29 (P120 — 20:21 GPT 독립감사 1번: 분봉 집계 재발) ─────────────────────
#  사고 실측(공개 커밋 154개 전수): 이 파일이 `COUNT(*)` 2.5초 예산을 넘기면 `db_stats` 가
#  **옛 `fetch_log.candles_saved` 합계**(절체 전 잔존값 3,585,670)로 폴백했고, 실제 KR 행 수
#  1,691,232 와 왕복 9회·33/154회 게시가 뒤집혔다(06:03~20:45, 진폭 ±1,894,438).
#  수리 원칙: 게시 봉 수(`candles_1m`)는 **원천 DB 행 수만** 쓴다. 폴백 사다리는
#    ① 원천 DB `MAX(rowid)` — 행 삭제가 없으면 COUNT(*)와 같다.
#       근거: 04:00 `--verify-counts` 가 `COUNT(*)=MAX(rowid)` 0오차(equal=true, 원본 직접)를
#       남기고(`mr_db_facts_verify.json`), 그 뒤 rowid 가 늘기만 했고 `MIN(rowid)=1` 이면
#       여전히 같다. 그 증거를 `audit.bars_source.verified` 에 함께 싣는다.
#    ② ①이 예산을 넘겼을 때만 `rowid > 직전 rowid` 증분 COUNT(범위 스캔이라 O(증분)).
#    ③ 직전 측정 캐시(나이를 싣고 stale=true).
#  `SUM(fetch_log.candles_saved)` 는 **진단 필드(`candles_1m_saved`)로만** 남기고 봉 수로 쓰지 않는다.
BARS_ROWID_BUDGET_S = float(os.environ.get("DASH_BARS_ROWID_BUDGET_S", "2.0"))
BARS_SIDE_BUDGET_S = float(os.environ.get("DASH_BARS_SIDE_BUDGET_S", "1.0"))
BARS_SIDE_TTL_S = float(os.environ.get("DASH_BARS_SIDE_TTL_S", "1800"))
VERIFY_FILE_CANDIDATES = (
    "scheduled-actions/📊-업비트-전진검증-채점/state/mr_db_facts_verify.json",
    "research/mr_db_facts_verify.json",
)
_VERIFY_CACHE = {"at": 0.0, "value": None}


def _db_identity(path):
    """DB 파일 신원 — 04:00 검증값이 **이 파일**의 것인지 판정하는 근거."""
    try:
        s = Path(path).stat()
        return {"file": Path(path).name, "size": s.st_size, "mtime": int(s.st_mtime),
                "inode": int(getattr(s, "st_ino", 0)), "device": int(getattr(s, "st_dev", 0))}
    except OSError as exc:
        return {"error": type(exc).__name__}


def _verify_record(key):
    """04:00 `--verify-counts` 기록을 읽는다(5분 경로에서 300초 캐시)."""
    now = time.time()
    if _VERIFY_CACHE["value"] is None or now - _VERIFY_CACHE["at"] > 300:
        doc = {}
        for rel in (str(state_root() / "mr_db_facts_verify.json"),) + VERIFY_FILE_CANDIDATES:
            doc = read_json(Path(rel)) or {}
            if doc:
                break
        _VERIFY_CACHE.update(value=doc if isinstance(doc, dict) else {}, at=now)
    return (_VERIFY_CACHE["value"] or {}).get(key) or {}


def _verified_equal_evidence(key, db_path):
    """`COUNT(*) = MAX(rowid)` 0오차 확인이 **지금 이 파일**에 대해 유효한가 → dict|None.

    조건: equal=true · 무효화 안 됨 · 원본에서 잰 값(복제본 아님) · 파일 신원(inode/device) 동일 ·
    크기가 줄지 않음. 하나라도 어긋나면 None(증거 없음) — 값은 MAX(rowid) 참고값으로만 쓴다.
    """
    rec = _verify_record(key)
    if not rec or rec.get("equal") is not True or rec.get("invalidated_epoch"):
        return None
    if rec.get("verified_for_source") is False:
        return None
    tgt = rec.get("verified_target")
    if tgt and tgt != "source":
        return None
    src = rec.get("source_identity") or rec.get("db_identity") or {}
    now_id = _db_identity(db_path)
    if now_id.get("error"):
        return None
    if src.get("inode") and now_id.get("inode") and (src["inode"] != now_id["inode"]
                                                     or src.get("device") != now_id.get("device")):
        return None
    if src.get("size") and now_id.get("size") and now_id["size"] < int(src["size"]):
        return None
    return {"verified_at": rec.get("checked_at") or rec.get("verified_at"),
            "count_exact_at_verify": rec.get("count_exact"),
            "rowid_at_verify": rec.get("rowid"),
            "verified_target": tgt or "source",
            "count_seconds_at_verify": rec.get("count_sec")}


def _guarded(conn, sql, budget_s, fetch="row"):
    """예산(budget_s) 안에서만 조회한다 — 넘으면 interrupt 되고 None(0·추정으로 덮지 않는다)."""
    deadline = time.monotonic() + max(0.2, budget_s)

    def _ph():
        return 1 if time.monotonic() > deadline else 0
    try:
        conn.set_progress_handler(_ph, 20000)
        cur = conn.execute(sql)
        return cur.fetchone() if fetch == "row" else cur.fetchone()[0]
    except sqlite3.Error:
        return None
    finally:
        try:
            conn.set_progress_handler(None, 0)
        except Exception:
            pass


def _iso_ts(value):
    """UP 은 ts_utc 가 ISO 문자열(UTC)이다 → KST 로 바꿔 표기한다(시각 오해 방지)."""
    if value is None:
        return None
    if isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(KST).strftime("%Y-%m-%dT%H:%M:%S")
        except Exception:
            return value[:19]
    try:
        return datetime.fromtimestamp(int(value), KST).strftime("%Y-%m-%dT%H:%M:%S")
    except Exception:
        return None


def _bars_count(db_path, sym_col, key=None):
    """실제 저장 봉 수 — **원천 DB 행 수**만. COUNT(*) 타임아웃 시 fetch_log 합계로 폴백하지 않는다.

    반환: {"bars", "sym_bars", "first", "last", "mode", "file", "method", "rowid", "rowid_min",
           "verified", "seconds", "stale"/"cache_age_s", "error"}
      method ∈ source_max_rowid_verified | source_max_rowid | source_rowid_incremental |
               replica_max_rowid | cached | unmeasured
    """
    t0 = time.time()
    db_path = Path(db_path)
    cache_p = state_root() / "candle_bars_cache.json"
    try:
        cache = json.loads(cache_p.read_text(encoding="utf-8"))
        if not isinstance(cache, dict):
            cache = {}
    except Exception:
        cache = {}
    rec = cache.get(db_path.stem) or {}
    out = {"method": "unmeasured", "file": db_path.name, "seconds": 0.0}
    conn = None
    mode = None
    file_used = db_path
    open_error = None
    try:
        import safe_ro
        # 원본 우선(prefer_replica=False) — 복제본은 분할·백필 뒤 뒤처질 수 있어 '라이브 보관량'이 아니다.
        # 2026-12-03 DOT01: 스냅숏 경로를 **쓸 수 있는 곳**(DASH_STATE_DIR 우선)으로 준다. 종전 None 은
        #   원본이 안 열리는 상태(S5 크래시·잠금)에서 마지막 폴백을 아예 없애 'unmeasured' 로 떨어졌다.
        conn, info = safe_ro.open_ro(db_path, timeout=1.0, retries=1,
                                     snap_dir=state_root() / "db_snapshots",
                                     health_path=state_root() / "db_read_health.json",
                                     label=db_path.stem, prefer_replica=False)
        mode = info.get("mode")
    except Exception as exc:
        open_error = "%s: %s" % (type(exc).__name__, str(exc)[:140])
        try:
            import wal_replica
            rep, rinfo = wal_replica.resolve_reader(db_path, max_age_s=1800)
            if rinfo.get("used") == "replica" and Path(rep).exists():
                conn = sqlite3.connect("file:%s?mode=ro" % rep, uri=True, timeout=2)
                conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
                mode = "replica_ro"
                file_used = Path(rep)
                out["replica_reason"] = "source_open_failed"
        except Exception as exc2:
            open_error = (open_error or "") + " | replica: %s: %s" % (type(exc2).__name__,
                                                                      str(exc2)[:100])
    rowid = rowid_min = None
    if conn is not None:
        # 실측(콜드 260MB 사본): MAX(rowid) 0.01s · MIN(rowid)(ORDER ASC LIMIT 1) 0.01s ·
        #   COUNT(*) 21.5s · MIN/MAX(ts_utc) 18.3s. **한 질의에 MAX 와 MIN(rowid) 를 같이 놓으면
        #   SQLite 가 한쪽만 최적화하고 나머지를 전수 스캔한다**(실측 21.5초) — 반드시 따로 묻는다.
        g = _guarded(conn, "SELECT MAX(rowid) FROM candles_1m", BARS_ROWID_BUDGET_S, fetch="scalar")
        if g is not None:
            rowid = int(g)
        else:
            out["rowid_measure"] = "budget_or_error(%.1fs)" % BARS_ROWID_BUDGET_S
        g2 = _guarded(conn, "SELECT rowid FROM candles_1m ORDER BY rowid ASC LIMIT 1",
                      BARS_SIDE_BUDGET_S, fetch="scalar")
        if g2 is not None:
            rowid_min = int(g2)
        # ② 증분: ① 이 예산을 넘겼고 원본을 열었고 직전 rowid 가 있으면 rowid 범위만 센다.
        if (rowid is None and mode in ("ro", "snapshot_backup", "snapshot_cached")
                and isinstance(rec.get("rowid"), int) and isinstance(rec.get("bars"), int)):
            got = _guarded(conn, "SELECT COUNT(*) FROM candles_1m WHERE rowid > %d" % int(rec["rowid"]),
                           BARS_SIDE_BUDGET_S, fetch="scalar")
            if got is not None:
                rowid = int(rec["rowid"]) + int(got)
                rowid_min = int(rec.get("rowid_min") or 1)
                out["incremental"] = {"base_rowid": int(rec["rowid"]), "rows_added": int(got)}
                out["method"] = "source_rowid_incremental"
        # 종목 수 — 인덱스 스캔(콜드 0.08~0.11s). rowid 가 그대로면 캐시가 곧 사실이다.
        syms = None
        if isinstance(rec.get("sym_bars"), int) and rowid is not None and rec.get("rowid") == rowid:
            syms = int(rec["sym_bars"])
            out["symbols_source"] = "cached_rowid_unchanged"
        else:
            got = _guarded(conn, "SELECT COUNT(DISTINCT %s) FROM candles_1m" % sym_col,
                           BARS_SIDE_BUDGET_S, fetch="scalar")
            if got is not None:
                syms = int(got)
                out["symbols_source"] = "measured"
            elif isinstance(rec.get("sym_bars"), int):
                syms = int(rec["sym_bars"])
                out["symbols_source"] = "cached_budget"
        # 기간(첫 봉): append-only DB 에서 **바뀌지 않는 값** — 한 번 정확히 잰 값(MIN(ts_utc))은
        #   계속 쓴다(6시간마다 근사값으로 덮어써 게시값이 흔들리지 않게). 정확값이 없을 때만
        #   첫 행(rowid=1)의 시각을 근사값으로 쓰고 `first_exact=false` 로 남긴다.
        #   정확값 측정은 `--measure-window`(오프라인, 시장당 10~20초)가 한다.
        if rec.get("first") and (rec.get("first_exact") is True or "first_exact" not in rec):
            first = rec["first"]
            out["window_first_source"] = "cached_exact"
            out["first_exact"] = True
        elif rec.get("first") and (time.time() - float(rec.get("first_at") or rec.get("at") or 0)) < 21600:
            first = rec["first"]
            out["window_first_source"] = "cached"
            out["first_exact"] = False
        else:
            first = None
        if first is None and rowid_min in (None, 1):
            got = _guarded(conn, "SELECT ts_utc FROM candles_1m WHERE rowid = 1",
                           BARS_SIDE_BUDGET_S, fetch="scalar")
            if got is not None:
                first = _iso_ts(got)
                out["window_first_source"] = "rowid_head(1번 행 시각 — MIN(ts_utc) 와 다를 수 있다)"
                out["first_exact"] = False
        # 기간(마지막 봉): ① 예산 안이면 MAX(ts_utc) 실측 ② rowid 가 그대로면(=DB 가 안 변했다)
        #   직전 정확값 ③ ts 단독 인덱스로 꼬리 하나(ORDER BY ts_utc DESC, O(1)) ④ 최후에 rowid 꼬리.
        #   P122(D1): 종전에는 ③ 이 없어서 MAX 가 1.0초 예산을 넘기면(=KR 은 ts 단독 인덱스가 없어
        #   매번 11.32초) 바로 rowid 꼬리로 떨어졌고, 그것이 "가장 나중에 쓰인 종목의 늦은 봉"
        #   (11:12:59 거래량 0)을 시장 최신봉으로 게시해 10~33분 틀린 값이 나갔다. 이제
        #   ① 이 실제로 성공하고(KR/US `ix_candles_1m_ts` 생성, 실측 0.03초), 인덱스가 없거나
        #   쿼리가 막히더라도 ③ 이 O(1) 로 같은 정의(MAX(ts_utc))를 제공한다.
        # A248(2026-12-08): KR 라이브 DB 에서 `ix_candles_1m_ts` 를 지웼다(수집 쓰기 1,801행 3.79→0.18초).
        #   인덱스가 없으면 MAX(ts_utc) 는 전 구간 스캔(콜드 실측 10.3초)이라 1.0초 예산을 넘기고
        #   곧바로 rowid 꼬리(과거 10~33분 오차 사고의 그 값)로 떨어진다. 수집기가 커밋마다 갱신하는
        #   `db_meta.max_ts_utc` 를 먼저 읽는다(1행 PK 조회, 표가 없는 DB 는 종전 경로).
        meta_last = None
        try:
            _row = conn.execute("SELECT value FROM db_meta WHERE key='max_ts_utc'").fetchone()
            if _row and str(_row[0] or "").strip():
                meta_last = int(_row[0])
        except (sqlite3.Error, TypeError, ValueError):
            meta_last = None
        got = meta_last if meta_last is not None else _guarded(
            conn, "SELECT MAX(ts_utc) FROM candles_1m", 1.0, fetch="scalar")
        if got is not None:
            last = _iso_ts(got)
            out["window_last_source"] = ("db_meta.max_ts_utc" if meta_last is not None else "measured_max_ts")
            out["last_exact"], out["last_exact_at"] = last, time.time()
        elif rec.get("last_exact") and rowid is not None and rec.get("rowid") == rowid:
            last = rec["last_exact"]
            out["window_last_source"] = "cached_exact_rowid_unchanged"
            out["last_exact"] = last
            out["last_exact_at"] = rec.get("last_exact_at")
        else:
            got = _guarded(conn, "SELECT ts_utc FROM candles_1m ORDER BY ts_utc DESC LIMIT 1",
                           BARS_SIDE_BUDGET_S, fetch="scalar")
            if got is not None:
                last = _iso_ts(got)
                out["window_last_source"] = "index_ts_desc"
                out["last_exact"], out["last_exact_at"] = last, time.time()
            else:
                got = _guarded(conn, "SELECT ts_utc FROM candles_1m ORDER BY rowid DESC LIMIT 1",
                               BARS_SIDE_BUDGET_S, fetch="scalar")
                last = _iso_ts(got) if got is not None else rec.get("last")
                out["window_last_source"] = "rowid_tail" if got is not None else "cached"
        # P122(D1): 봉별 최초 수신 원장(bar_receipts, ix_bar_receipts_at)으로 "지금까지 실제로 받아 둔
        #   최신 봉"을 병기한다. 게시되는 `last` 는 DB 의 MAX(ts_utc) 이고, 그 둘이 다르면 수집 지연이다.
        #   받은 지 1시간이 넘은 원장만 있는 시장(주말·장 마감)은 이 값을 쓰지 않는다(미측정으로 둔다).
        _now = int(time.time())
        recv = _guarded(conn, "SELECT MAX(bar_ts) FROM bar_receipts WHERE received_at >= %d" % (_now - 3600),
                        0.5, fetch="scalar")
        if recv is not None:
            out["latest_received"] = _iso_ts(recv)
            out["latest_received_source"] = "bar_receipts.max(bar_ts) received_at>=now-3600s"
        else:
            out["latest_received"] = None
            out["latest_received_source"] = "unmeasured(no_receipt_in_last_hour)"
        out["sym_bars"] = syms
        out["first"], out["last"] = first, last
    try:
        if conn is not None:
            conn.close()
    except Exception:
        pass

    ver = _verified_equal_evidence(key, db_path) if (key and file_used == db_path) else None
    bars = None
    _rec_is_source = str(rec.get("method") or "").startswith(("source_max_rowid", "source_rowid"))
    if (file_used != db_path and _rec_is_source and isinstance(rec.get("bars"), int)
            and rec.get("bars") > 0):
        # 원본 열기 실패 → 복제본은 **다른 파일**이다(21:00 실측 −19,247봉, 13:18엔 +31,667봉).
        #   같은 정의(원천 실측)의 직전 캐시가 있으면 그것을 쓰고, 복제본 값은 기록만 한다.
        out["replica_rowid_max"] = rowid
        out["replica_note"] = "원본 열기 실패 — 복제본(다른 파일) 값은 라이브 보관량이 아니라 쓰지 않는다"
        bars = int(rec["bars"])
        out["method"] = "cached"
        out["stale"] = True
        out["cache_age_s"] = round(time.time() - float(rec.get("at") or 0), 1)
        rowid = None
    if rowid is not None:
        if rowid_min is not None and rowid_min != 1:
            # 앞쪽 행이 지워졌다 → MAX(rowid) 는 행 수가 아니다(정직하게 미측정으로 남긴다).
            out["deletion_flagged"] = {"rowid_min": rowid_min,
                                       "note": "MIN(rowid)>1 — 행 삭제·재적재가 있었다. MAX(rowid) 는 행 수가 아니다"}
        elif rowid > 0:
            bars = int(rowid)
            if out["method"] == "unmeasured":
                if file_used != db_path:
                    out["method"] = "replica_max_rowid"
                elif ver and (ver.get("rowid_at_verify") is None
                              or rowid >= int(ver["rowid_at_verify"])):
                    out["method"] = "source_max_rowid_verified"
                    if ver.get("rowid_at_verify") is not None:
                        ver["rows_since_verify"] = int(rowid) - int(ver["rowid_at_verify"])
                else:
                    out["method"] = "source_max_rowid"
    if bars is None and isinstance(rec.get("bars"), int) and rec.get("bars") > 0:
        bars = int(rec["bars"])
        out["method"] = "cached"
        out["stale"] = True
        out["cache_age_s"] = round(time.time() - float(rec.get("at") or 0), 1)
    if bars is None and open_error:
        out["error"] = open_error
    out.update({"bars": bars, "rowid": rowid, "rowid_min": rowid_min, "mode": mode,
                "file": file_used.name, "verified": ver,
                "measured_at": now_kst().strftime("%Y-%m-%dT%H:%M:%S"),
                "read_source": ("source" if file_used == db_path else "replica"),
                "seconds": round(time.time() - t0, 2)})
    if bars is not None and str(out.get("method") or "").startswith(("source_max_rowid", "source_max_rowid_verified",
                                                                      "source_rowid", "replica_max_rowid")):
        try:
            cache[db_path.stem] = {"bars": int(bars), "rowid": rowid, "rowid_min": rowid_min,
                                   "sym_bars": out.get("sym_bars"),
                                   "first": out.get("first"), "last": out.get("last"),
                                   "first_at": ((rec.get("first_at") or rec.get("at"))
                                                if out.get("window_first_source") in ("cached", "cached_exact")
                                                else time.time()),
                                   "first_exact": bool(out.get("first_exact")),
                                   "last_exact": out.get("last_exact") or rec.get("last_exact"),
                                   "last_exact_at": out.get("last_exact_at") or rec.get("last_exact_at"),
                                   "at": time.time(),
                                   "method": out["method"], "file": file_used.name, "mode": mode}
            tmp = cache_p.with_suffix(".tmp")
            tmp.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, cache_p)
        except Exception:
            pass
    return out


def _int_or_none(value):
    return int(value) if isinstance(value, int) else None


def _apply_measured(out, actual, keep_window=False):
    """실측 봉 수를 out 에 적용한다. 측정값이 없으면 **null 로 둔다**(0·fetch_log 합계로 덮지 않는다)."""
    bars = actual.get("bars")
    if not isinstance(bars, int) or bars <= 0:
        out.setdefault("candles_1m", None)
        out.setdefault("candles_1m_query", None)
        return False
    out["candles_1m"] = int(bars)
    out["candles_1m_query"] = "MAX(rowid)"
    out["candles_1m_method"] = actual.get("method")
    out["candles_1m_measured_at"] = actual.get("measured_at")
    ver = actual.get("verified") or {}
    if ver.get("verified_at"):
        out["candles_1m_verified_at"] = ver.get("verified_at")
        out["candles_1m_verified_rows_since"] = ver.get("rows_since_verify")
    if actual.get("stale"):
        out["candles_1m_stale"] = True
        out["candles_1m_cache_age_s"] = actual.get("cache_age_s")
    if isinstance(actual.get("sym_bars"), int) and actual["sym_bars"] > 0:
        out["symbols"] = int(actual["sym_bars"])
    # 수집기가 자기 DB 에서 잰 첫/마지막 봉이 있으면 그것이 더 정확하다(우리 값은 rowid 기반 근사).
    if actual.get("last") and not (keep_window and out.get("last_candle_kst")):
        out["last_candle_kst"] = actual["last"]
    if actual.get("first") and not (keep_window and out.get("first_candle_kst")):
        out["first_candle_kst"] = actual["first"]
    return True


def _bars_source_block(actual, key=None, identity=None):
    """`audit.bars_source` — 봉 수가 **어느 파일의 무엇으로** 나왔는지를 한 블록으로 분리 기록한다."""
    method = actual.get("method") or "unmeasured"
    ver = actual.get("verified") or {}
    return {
        "field": "candles_1m",
        "method": method,
        "method_note": {
            "source_max_rowid_verified": ("원천 DB MAX(rowid) + 04:00 COUNT(*)=MAX(rowid) 0오차 확인"
                                          "(그 뒤 append 만 있음)"),
            "source_max_rowid": "원천 DB MAX(rowid) 참고값(04:00 확인 증거가 무효·없음)",
            "source_rowid_incremental": "직전 rowid 이후 증분 COUNT(MAX(rowid) 예산 초과 시)",
            "replica_max_rowid": "원본 열기 실패 → 복제본 MAX(rowid) (뒤처질 수 있음)",
            "cached": "직전 측정 캐시(나이·stale 표기)",
            "unmeasured": "미측정(null) — 0 이나 fetch_log 합계로 덮지 않았다",
        }.get(method, method),
        "file": actual.get("file"),
        "read_source": actual.get("read_source"),
        "read_mode": actual.get("mode"),
        "rowid_max": actual.get("rowid"),
        "rowid_min": actual.get("rowid_min"),
        "measured_at": actual.get("measured_at"),
        "seconds": actual.get("seconds"),
        "verified": ({"verified_at": ver.get("verified_at"),
                      "count_exact_at_verify": ver.get("count_exact_at_verify"),
                      "rowid_at_verify": ver.get("rowid_at_verify"),
                      "rows_since_verify": ver.get("rows_since_verify"),
                      "target": ver.get("verified_target")} if ver else None),
        "incremental": actual.get("incremental"),
        "deletion_guard": actual.get("deletion_flagged"),
        "stale": bool(actual.get("stale")), "cache_age_s": actual.get("cache_age_s"),
        "error": actual.get("error"),
        "forbidden_fallback": "SUM(fetch_log.candles_saved) 는 candles_1m 에 쓰지 않는다(진단 필드 candles_1m_saved 전용)",
        "db_identity": identity,
        "key": key,
    }


def db_stats(db_path, sym_col, stats_path=None, cache_key=None):
    """1분봉 DB 통계 — 27차 P0-A: 실패를 0건으로 덮어쓰지 않는다.

    ① 수집기가 자기 state/에 남긴 `dashboard_stats.json`(있으면)을 먼저 쓴다.
       수집 액션은 자기 state/ 밖에 쓸 수 없고, 대시보드 푸시는 다른 액션(샌드박스)에서 돌기 때문에
       WAL DB 를 밖에서 read-only 로 열면 `-shm` 을 만들지 못해 실패할 수 있다(2026-11-20 관측).
    ② 없으면 직접 읽되, 잠금 같은 일시 오류는 짧게 재시도하고 **실패 사유를 out['error'] 에 남긴다**.
    ③ 그래도 실패하면 마지막 성공값(last-good)을 쓰고 stale 표시를 단다(0건으로 보이지 않게).
    """
    out = {
        "available": False,
        "candles_1m": None,
        "symbols": 0,
        "first_candle_kst": None,
        "last_candle_kst": None,
        "fetch_ok": 0,
        "fetch_rows": 0,
        "last_fetched_at": None,
        "source": None,
    }
    audit = {"universe_def": "fetch_log rows (감시 종목 1행/종목)",
             "bars_query": "SELECT COUNT(*) FROM candles_1m",
             "saved_query": "SELECT COALESCE(SUM(candles_saved),0) FROM fetch_log",
             "generated_at": now_kst().strftime("%Y-%m-%dT%H:%M:%S+09:00")}
    read_path = _reader_path(db_path)
    audit["read_source"] = ("replica" if read_path != db_path else "source")
    if db_path.exists():
        try:
            stt = db_path.stat()
            audit["db_identity"] = {"file": db_path.name, "size": stt.st_size,
                                    "mtime": int(stt.st_mtime)}
        except Exception:
            pass
    # P120: 봉 수는 **원천 DB 행 수**만 쓴다(COUNT(*) 타임아웃 → fetch_log 합계 폴백 금지).
    actual = (_bars_count(db_path, sym_col, cache_key) if db_path.exists()
              else {"error": "db_missing", "method": "unmeasured"})
    audit["bars_actual"] = {k: v for k, v in actual.items() if k != "verified"}
    audit["bars_query"] = ("SELECT MAX(rowid) FROM candles_1m — COUNT(*) 전체 스캔은 쓰지 않는다"
                           "(04:00 --verify-counts 가 COUNT(*)=MAX(rowid) 0오차 확인)")
    audit["bars_source"] = _bars_source_block(actual, key=cache_key,
                                             identity=audit.get("db_identity"))
    if stats_path is not None:
        st = _stats_file(stats_path)
        if st:
            out.update(st)
            cnt_saved = int(st.get("candles_1m") or 0)
            out.update(available=True, source="collector_stats",
                       candles_1m_saved=cnt_saved,
                       candles_1m_saved_source="collector_stats(수집기 SUM(fetch_log.candles_saved) 성격)",
                       candles_1m_actual=_int_or_none(actual.get("bars")),
                       candle_count_delta=((int(actual["bars"]) - cnt_saved)
                                           if isinstance(actual.get("bars"), int) else None),
                       audit=audit)
            out["candles_1m"] = None
            out["candles_1m_query"] = None
            _apply_measured(out, actual, keep_window=True)
            out.update(_counter_fields(db_path, cache_key, out))
            return out
    if not read_path.exists():
        out["error"] = "db_missing"
        return out
    last_exc = None
    for attempt in range(2):
        try:
            conn = sqlite3.connect("file:%s?mode=ro" % read_path, uri=True, timeout=4)
            try:
                cur = conn.cursor()
                cols = {r[1] for r in cur.execute("PRAGMA table_info(fetch_log)")}
                total, syms, rows, ok, fetched = cur.execute(
                    """
                    SELECT COALESCE(SUM(candles_saved), 0),
                           COUNT(CASE WHEN candles_saved > 0 THEN 1 END),
                           COUNT(*),
                           COUNT(CASE WHEN status = 'ok' THEN 1 END),
                           MAX(last_fetched_at)
                    FROM fetch_log
                    """
                ).fetchone()
                if "earliest_kst" in cols and "latest_kst" in cols:
                    first, last = cur.execute(
                        "SELECT MIN(earliest_kst), MAX(latest_kst) FROM fetch_log"
                    ).fetchone()
                else:
                    first, last = None, iso_short(fetched)
            finally:
                conn.close()
            out.update(
                {
                    "available": True,
                    "candles_1m_saved": int(total),
                    "candles_1m_saved_source": "db_read(SUM(fetch_log.candles_saved))",
                    "candles_1m_actual": _int_or_none(actual.get("bars")),
                    "candle_count_delta": (int(actual["bars"]) - int(total)
                                           if isinstance(actual.get("bars"), int) else None),
                    "symbols": int(actual.get("sym_bars") or syms),
                    "fetch_ok": int(ok),
                    "fetch_rows": int(rows),
                    "last_fetched_at": iso_short(fetched),
                    "source": "db_read",
                    "audit": audit,
                }
            )
            # 기간은 원천 DB 실측(MAX/MIN ts)을 우선하고, 없으면 fetch_log 의 수집 기록을 쓴다.
            out["first_candle_kst"] = actual.get("first") or first
            out["last_candle_kst"] = actual.get("last") or last
            out["candles_1m"] = None
            out["candles_1m_query"] = None
            _apply_measured(out, actual)
            out.update(_counter_fields(db_path, cache_key, out))
            return out
        except Exception as exc:  # 잠금·반쯤 쓰인 db — 페이지를 멈추지 않되 사유를 남긴다
            last_exc = exc
            if attempt == 0:
                time.sleep(0.3)
    out["error"] = "%s: %s" % (type(last_exc).__name__, str(last_exc)[:160])
    log_export_error(db_path.name, out["error"])
    good = last_good().get(cache_key or db_path.parent.name)
    # P120: last-good 은 **원천 DB 실측값**(method=source_*)만 믿는다. 그 표시가 없는 옛 기록은
    #   카운터 잔존값(예: KR 3,585,670)일 수 있으므로 쓰지 않는다(값을 지우지는 않는다).
    if good and not str(good.get("method") or "").startswith(("source_max_rowid", "source_rowid")):
        audit["last_good_rejected"] = {
            "value": good.get("candles_1m"), "method": good.get("method"), "captured_at": good.get("captured_at"),
            "reason": "원천 DB 실측 표시(method=source_*)가 없다 — P120 이전에 저장된 값이라 봉 수로 쓰지 않는다"}
        good = None
    if good:
        out.update({k: good.get(k) for k in ("candles_1m", "symbols", "first_candle_kst",
                                            "last_candle_kst", "fetch_ok", "fetch_rows",
                                            "last_fetched_at")})
        out["stale"] = True
        out["stale_since"] = good.get("captured_at")
        out["source"] = "last_good"
        # 마지막 정상값의 측정 방법을 그대로 밝힌다(fetch_log 합계로 채우지 않는다).
        out["candles_1m_query"] = "last_good"
        out["candles_1m_method"] = "last_good(%s)" % (good.get("method") or "미기록")
    out.update(_counter_fields(db_path, cache_key, out))
    return out


def _stats_file(path):
    """수집기가 남긴 dashboard_stats.json — 30분 이내 것만 믿는다."""
    try:
        if not path.exists() or time.time() - path.stat().st_mtime > 1800:
            return None
        d = json.loads(path.read_text(encoding="utf-8"))
        if not d or int(d.get("candles_1m") or 0) <= 0:
            return None
        return {
            "candles_1m": int(d.get("candles_1m") or 0),
            "symbols": int(d.get("symbols") or 0),
            "first_candle_kst": d.get("first_candle_kst"),
            "last_candle_kst": d.get("last_candle_kst"),
            "fetch_ok": int(d.get("fetch_ok") or 0),
            "fetch_rows": int(d.get("fetch_rows") or 0),
            "last_fetched_at": d.get("last_fetched_at"),
        }
    except Exception:
        return None


def state_root():
    """쓸 수 있는 곳 — 채점 액션에서 돌 때는 그 액션의 state/ 를 DASH_STATE_DIR 로 받는다."""
    return Path(os.environ.get("DASH_STATE_DIR") or (WORKSPACE / "research"))


# ── 2026-11-28 (97차 0031 감사 대응 B): `candles_saved` 정의·절체 전 잔존값 표기 ──────────
#   감사가 "UP 936,213 vs 수집 로그 1,345,234 = 409,021 차이"를 유실로 읽은 원인은 (a) 코드가
#   그 값을 '누적 수집 카운터'로 설명한 것, (b) 절체 전 카운터가 남은 시장 수를 게시하지 않은 것이다.
#   여기서 시장별 마지막 절체 시각(manifest)과 그 이전에 마지막 갱신된 fetch_log 행 수를 세어 싣는다.
SPLIT_MANIFESTS = {
    "upbit": ("scheduled-actions/📈-업비트-모의투자-분석/state/archive/up_history_manifest.json", "cutovers"),
    "kr": ("scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive/kr_history_manifest.json", "cutover_at_kst"),
    "us": ("scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_history_manifest.json", "cutovers"),
}
_SPLIT_CACHE = {}
COUNTER_STALE_TTL_S = 1800.0
CANDLES_SAVED_NOTE = (
    "`candles_saved` 는 누적 수집량이 아니라 **그 시장을 마지막으로 갱신한 시점의 행 수**를 덮어쓴 값이다"
    "(수집기 fetch_log upsert). 절체·미갱신 시장은 절체 전(아카이브 포함) 값이 남아 "
    "`candle_count_delta`·`candles_1m` 합계가 라이브 행 수와 다르게 나온다 — 유실 지표가 아니다. "
    "봉 보존량은 라이브∪아카이브로 따로 센다(US는 markets.us.history, UP/KR은 각 state/archive manifest).")


def split_cutover(key, workspace=WORKSPACE):
    """시장별 마지막 절체(분할) 시각 — fetch_log 카운터 잔존 판정의 기준. 없으면 None."""
    if key in _SPLIT_CACHE:
        return _SPLIT_CACHE[key]
    rel, kind = SPLIT_MANIFESTS.get(key, (None, None))
    out = None
    if rel:
        d = read_json(workspace / rel) or {}
        if kind == "cutovers":
            cuts = d.get("cutovers") or []
            if cuts:
                out = (cuts[-1] or {}).get("at_kst")
        else:
            out = d.get("cutover_at_kst") or d.get("updated_at_kst")
    _SPLIT_CACHE[key] = out
    return out


def counter_stale(db_path, key, workspace=WORKSPACE):
    """절체 시각 이전에 마지막 갱신된 fetch_log 행(시장) 수와 그 candles_saved 합.

    fetch_log 는 시장/종목 1행이므로 ≤3,218행 — 집계 1회는 수 ms 다. 30분 캐시한다.
    실패는 0 으로 위장하지 않고 `error` 로 남긴다(값이 없으면 문구에서 뺀다).
    """
    cut = split_cutover(key, workspace)
    if not cut:
        return None
    cache_p = state_root() / "counter_stale_cache.json"
    try:
        cache = json.loads(cache_p.read_text(encoding="utf-8"))
        if not isinstance(cache, dict):
            cache = {}
    except Exception:
        cache = {}
    hit = cache.get(key) or {}
    if hit.get("at") and hit.get("cutover") == cut and (time.time() - float(hit["at"])) < COUNTER_STALE_TTL_S:
        return dict(hit, cached=True)
    try:
        conn = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True, timeout=2)
        try:
            st = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(candles_saved),0) FROM fetch_log "
                "WHERE last_fetched_at IS NULL OR last_fetched_at < ?", (cut,)).fetchone()
            tot = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(candles_saved),0) FROM fetch_log").fetchone()
        finally:
            conn.close()
        res = {"cutover": cut, "markets": int(st[0] or 0), "saved_sum": int(st[1] or 0),
               "total_markets": int(tot[0] or 0), "total_saved": int(tot[1] or 0), "at": time.time()}
    except Exception as exc:
        return {"cutover": cut, "error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}
    cache[key] = res
    try:
        tmp = cache_p.with_suffix(".tmp")
        tmp.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, cache_p)
    except Exception:
        pass
    return dict(res, cached=False)


def _counter_fields(db_path, key, out):
    """봉 수 정의·카운터 기준시각·절체 전 잔존 시장 수·delta 사유를 붙인다(표시 계층만)."""
    cs = counter_stale(db_path, key) if key else None
    delta = out.get("candle_count_delta")
    reason = None
    if delta is None:
        reason = ("이번 회차 원천 DB 행 수 미측정(원본 열기 실패 또는 rowid 조회 예산 초과) — delta 계산 불가. "
                  "`candles_saved` 합 %s봉에는 절체 전 잔존 %s개 시장이 포함될 수 있다"
                  % (format(int(out.get("candles_1m_saved") or 0), ","),
                     (cs or {}).get("markets") if cs and not cs.get("error") else "(집계 불가)"))
    else:
        saved = int(out.get("candles_1m_saved") or 0)
        if abs(int(delta)) <= max(1000, abs(saved) // 1000):
            reason = "원천 DB 행 수와 수집 로그 합계가 사실상 같다(차이 %+d봉)" % int(delta)
        elif cs and cs.get("error"):
            reason = "절체 전 카운터 잔존 가능(집계 실패: %s) — 유실 지표 아님" % cs["error"]
        elif cs and cs.get("markets"):
            reason = ("절체(%s) 이전에 마지막 갱신된 시장 %d/%d개 — 그 candles_saved 합 %s봉이 절체 전"
                      "(아카이브 포함) 행 수로 남아 차이 %+d봉을 만든다. 유실 아님"
                      % (cs.get("cutover"), cs["markets"], cs.get("total_markets") or 0,
                         format(cs["saved_sum"], ","), int(delta)))
        else:
            reason = "절체·미갱신 시장의 카운터 잔존값 차이(%+d봉) — 유실 지표 아님" % int(delta)
    return {
        "candles_1m_saved_note": CANDLES_SAVED_NOTE,
        "counter_as_of": out.get("last_fetched_at"),
        "counter_stale": ({k: v for k, v in (cs or {}).items() if k != "at"} or None),
        "candle_count_delta_reason": reason,
    }


# ── 2026-11-28 (97차 0031 감사 대응 C): 3시장 '실제 분석 종목 수' 게시 ──────────────
#   감사 3번: 공개 시장 블록에 스캔/분석 종목 필드가 **없어서**(null 이 아니라 부재) 소비자가
#   '미확인'으로 읽었다. scan_coverage 문서 1개를 읽어 시장별로 싣는다(추가 DB 조회 0).
#   후보: ① DASH_STATE_DIR/scan_coverage_latest.json — 5분 check(⓪-2)가 15분 TTL 로 갱신하는 사본
#         ② research/evaluation_summaries/scan_coverage_latest.json — 전체 실행이 쓰는 정본
#   둘 중 `as_of` 가 더 새로운 것을 쓰고, 1시간이 넘으면 stale=true 로 값은 유지한다.
SCAN_COV_TTL_S = 3600
SCAN_MARKET_KEYS = {"upbit": "UP", "kr": "KR", "us": "US"}


def _scan_cov_candidates():
    out = []
    d = os.environ.get("DASH_STATE_DIR")
    if d:
        out.append((Path(d) / "scan_coverage_latest.json", "state_cache"))
    out.append((WORKSPACE / "research" / "evaluation_summaries" / "scan_coverage_latest.json", "research"))
    return out


def scan_coverage_block(workspace=WORKSPACE):
    """3시장 분석 종목 수(대상·완료·제외·미처리) — 파일 읽기 1회. 문서가 없으면 available=false."""
    best, kind = None, None
    for p, k in _scan_cov_candidates():
        d = read_json(p)
        if not isinstance(d, dict) or not isinstance(d.get("markets"), dict):
            continue
        if best is None or str(d.get("as_of") or "") > str(best.get("as_of") or ""):
            best, kind = d, k
    if best is None:
        return {"available": False,
                "note": "scan_coverage_latest.json 없음(5분 check ⓪-2 사본·research 정본 모두) — 분석 종목 수 미연결"}
    age = None
    try:
        ts = datetime.fromisoformat(str(best.get("as_of")))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=KST)
        age = int((now_kst() - ts).total_seconds())
    except Exception:
        age = None
    stale = None if age is None else age > SCAN_COV_TTL_S
    per = {}
    for key, mk in SCAN_MARKET_KEYS.items():
        b = (best.get("markets") or {}).get(mk) or {}
        if not b:
            continue
        sess = b.get("session_state")
        judged = b.get("judged")
        if judged is None:
            judged = sess not in ("preopen", "holiday")
        note = None
        if not b.get("ok", True):
            note = "수집 상태 읽기 실패: %s" % (b.get("error") or "원인 미기록")
        elif judged is False:
            note = (("휴장·개장 전(세션 %s) — 완료 0은 스캔 실패가 아니다" % (sess or "미상"))
                    if not b.get("completed")
                    else ("휴장·개장 전(세션 %s) — 완료 %s는 그 세션·마지막 거래일 기준이다"
                          % (sess or "미상", format(int(b.get("completed") or 0), ","))))
        per[key] = {
            "market": mk, "as_of": best.get("as_of"), "date": best.get("date"),
            "cut": best.get("cut"), "session_state": sess, "judged": judged,
            "target": b.get("target"), "completed": b.get("completed"),
            "excluded": b.get("excluded"), "quarantined": b.get("quarantined"),
            "unprocessed": b.get("unprocessed"), "coverage_pct": b.get("coverage_pct"),
            "completed_basis": b.get("completed_basis"), "note": note,
        }
    tot = [per[k] for k in SCAN_MARKET_KEYS if k in per]
    ok_nums = bool(tot) and all(isinstance(x.get("target"), int) and isinstance(x.get("completed"), int)
                               for x in tot)
    judged = [x for x in tot if x.get("judged") is not False]
    unjudged = [x["market"] for x in tot if x.get("judged") is False]
    agg = None
    if ok_nums:
        t_tgt = sum(x["target"] for x in tot)
        agg = {"target": t_tgt, "completed": sum(x["completed"] for x in tot),
               "unprocessed": sum(int(x.get("unprocessed") or 0) for x in tot),
               "coverage_pct": (round(100.0 * sum(x["completed"] for x in tot) / t_tgt, 1)
                                if t_tgt else None),
               "unjudged_markets": unjudged,
               "note": (("휴장·개장 전(judged=false) 시장: %s — 완료 수는 그 세션·마지막 거래일 기준"
                         "(0이면 스캔 실패가 아니다)" % ", ".join(unjudged)) if unjudged else None)}
        if judged:
            j_tgt = sum(x["target"] for x in judged)
            agg["judged_target"] = j_tgt
            agg["judged_completed"] = sum(x["completed"] for x in judged)
            agg["judged_coverage_pct"] = (round(100.0 * sum(x["completed"] for x in judged) / j_tgt, 1)
                                          if j_tgt else None)
    age_note = None
    if stale:
        age_note = ("스캔 커버리지 문서가 %s초 전 것 — 5분 check ⓪-2(state 사본, TTL 900초)와 "
                    "research 정본을 확인할 것" % age)
    return {
        "available": True, "source_kind": kind, "as_of": best.get("as_of"),
        "age_sec": age, "stale": stale, "producer": best.get("producer"),
        "markets": per,
        "totals": agg,
        "definition": "완료 = 그 세션(장중) 1분봉을 가진 종목 · 대상 = 수집기 fetch_log 고유 종목 · "
                      "미처리 = 대상 − 완료 · excluded = 유니버스에서 걸러진 종목(수집기가 남기지 않으면 null)",
        "note": ("monitor/latest.json 이 아니라 scan_coverage.py 집계(경량 모드)다. "
                 "시장별 `judged=false` 는 휴장·개장 전이라 완료 0이 정상인 경우다"),
        "age_note": age_note,
    }


# ── 85차 트랙B: US 라이브 보관량과 **별도**로 라이브+아카이브 통합 고유 건수 ────────
#  배경: US 는 2026-11-24 14:50 KST 에 DB 를 라이브(최근 3세션)+이력 파트로 나눴다.
#  status.json 의 candles_1m 은 라이브 COUNT(*) 만 본다(데이터 손실이 아니라 보관 범위).
#  통합 수는 (5,950,226 같은) 고정값을 쓰지 않고 매번 실측·캐시해 **계산 시각과 함께** 싣는다.
#  계산 비용은 30분 캐시로 5분 푸시 예산(25초)을 지킨다.
US_HISTORY_TTL_S = 1800.0


def _db_minmax_count(path, timeout=10.0):
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=timeout)
    try:
        row = con.execute("SELECT MIN(ts_utc), MAX(ts_utc), COUNT(*) FROM candles_1m").fetchone()
        return {"min": row[0], "max": row[1], "bars": int(row[2] or 0)}
    finally:
        con.close()


def _iso_kst(epoch):
    if epoch is None:
        return None
    return datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%dT%H:%M:%S")


def _kst_to_epoch(value):
    """db_stats 가 준 KST 표기(문자열)를 epoch 초로. 실패하면 None(호출자가 직결 계측)."""
    if not value:
        return None
    try:
        return int(datetime.fromisoformat(str(value)[:19]).replace(tzinfo=KST).timestamp())
    except Exception:
        return None


def us_history_stats(live_db, live_bars=None, live_min=None, live_max=None):
    """라이브+아카이브 통합 고유 건수·기간·계산시각.

    비용 설계(5분 푸시 예산 보호 — 실측 근거)
      · 이력 파일은 불변이므로 (경로·크기·mtime) 서명별 COUNT/MIN/MAX 를 만료 없이 캐시한다.
      · 라이브 COUNT/MIN/MAX 는 호출자가 이미 센 값(db_stats 30분 캐시)을 넘겨받는다.
      · **겹침(overlap) 대조는 푸시 경로에서 하지 않는다** — 라이브가 뜨거운 상태에서 EXISTS
        조인이 실측 60초대까지 튄다. 겹침은 별도 오프라인 단계
        (`research/.p85_track_b/p85_us_unified_refresh.py`)가 재고, 여기서는 그 값과 **측정 시각**을 읽는다.
      · 겹침 측정값이 없으면 unified 를 상한(live+archive)으로 싣고 exact=false 로 밝힌다.
      · 조립된 값은 30분 캐시하고 계산 시각·소요·캐시 나이를 함께 싣는다.
    """
    t0 = time.time()
    cache_p = state_root() / "candle_bars_cache.json"
    try:
        cache = json.loads(cache_p.read_text(encoding="utf-8"))
    except Exception:
        cache = {}
    try:
        import us_history
        files = [Path(p) for p in us_history.history_files() if Path(p).exists()]
    except Exception as exc:
        return {"error": "%s: %s" % (type(exc).__name__, str(exc)[:120]),
                "seconds": round(time.time() - t0, 2)}
    sig = [[str(p), p.stat().st_size, int(p.stat().st_mtime)] for p in files]
    hit = cache.get("us_history") or {}
    if hit.get("signature") == sig and hit.get("at") and (time.time() - float(hit["at"])) < US_HISTORY_TTL_S:
        out = dict(hit.get("value") or {})
        out.update({"cached": True, "age_s": round(time.time() - float(hit["at"]), 1),
                    "seconds": round(time.time() - t0, 2)})
        return out
    try:
        if live_bars is None or live_min is None or live_max is None:
            # P120: 라이브 DB COUNT(*) 전체 스캔(US 실측 37초)은 5분 푸시 예산에 절대 넣지 않는다.
            prev = (cache.get("us_history") or {}).get("value") or {}
            if prev.get("unified_bars") is not None and hit.get("at"):
                out = dict(prev)
                out.update({"cached": True, "budget_limited": True, "live_values_missing": True,
                            "age_s": round(time.time() - float(hit["at"]), 1),
                            "seconds": round(time.time() - t0, 2)})
                return out
            live = _db_minmax_count(live_db)
            live_bars = live["bars"]
            live_min, live_max = live["min"], live["max"]
        file_cache = cache.get("us_hist_files") or {}
        parts = []
        archive_bars = 0
        starts = [live_min]
        prev_value = hit.get("value") or {}
        for i, p in enumerate(files):
            key = "%s|%s|%s" % (sig[i][0], sig[i][1], sig[i][2])
            st = file_cache.get(key)
            if not st:
                # 5분 푸시 예산 보호: 이 블록에서 이미 6초를 썼으면 세지 않고 직전 값을 그대로 쓴다.
                if time.time() - t0 > 6.0 and prev_value.get("unified_bars"):
                    out = dict(prev_value)
                    out.update({"cached": True, "budget_limited": True,
                                "age_s": round(time.time() - float(hit.get("at") or time.time()), 1),
                                "seconds": round(time.time() - t0, 2)})
                    return out
                st = _db_minmax_count(p)
                file_cache[key] = st
            archive_bars += st["bars"]
            if st["min"] is not None:
                starts.append(st["min"])
            parts.append({"name": p.name, "bars": st["bars"],
                          "from": _iso_kst(st["min"]), "to": _iso_kst(st["max"])})
        ov = cache.get("us_overlap") or {}
        ov_ok = bool(ov.get("signature") == sig and ov.get("rows") is not None)
        overlap = int(ov["rows"]) if ov_ok else None
        # 88차 마무리 2항: 서명이 바뀌었으면(부품 추가/교체) 정확히 다시 센다.
        # 다만 5분 대시보드 푸시(DASH_STATE_DIR 환경변수, 25초 예산)에서는 44초대 조인이
        # dash=124 3연속 타임아웃을 유발하므로 기존 캐시값(ov["rows"])을 재사용하고
        # exact=False로 표기해 25초 예산을 지킨다. (오프라인/04시 보고에서는 전체 재계산)
        fast_push_mode = bool(os.environ.get("DASH_STATE_DIR"))
        ov_refresh = None
        if not ov_ok and files and fast_push_mode and ov.get("rows") is not None:
            overlap = int(ov["rows"])
            ov_refresh = {"skipped": "fast_push_mode_reuse_cached", "cached_rows": overlap}
        elif not ov_ok and files:
            try:
                t_ov = time.time()
                _c = sqlite3.connect("file:%s?mode=ro" % live_db, uri=True, timeout=30)
                _c.execute("PRAGMA busy_timeout=30000")
                _c.execute("PRAGMA temp_store=memory")
                live_part = 0
                for _i, _p in enumerate(files):
                    _c.execute("ATTACH DATABASE ? AS ov%d" % _i, ("file:%s?mode=ro" % _p,))
                    live_part += _c.execute(
                        "select count(*) from main.candles_1m m join ov%d.candles_1m h "
                        "on h.symbol=m.symbol and h.ts_utc=m.ts_utc" % _i).fetchone()[0]
                part_part = 0
                pairs = []
                for _i in range(len(files)):
                    for _j in range(_i + 1, len(files)):
                        _n = _c.execute(
                            "select count(*) from ov%d.candles_1m a join ov%d.candles_1m b "
                            "on b.symbol=a.symbol and b.ts_utc=a.ts_utc" % (_i, _j)).fetchone()[0]
                        if _n:
                            part_part += _n
                            pairs.append({"a": Path(files[_i]).name, "b": Path(files[_j]).name, "keys": _n})
                _c.close()
                ov = {"signature": sig, "rows": live_part + part_part,
                      "checked_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
                      "method": "exact_union_incl_part_part",
                      "detail": {"live_part_overlap": live_part, "part_part_overlap": part_part,
                                 "pairs": pairs}}
                cache["us_overlap"] = ov
                ov_ok = True
                ov_refresh = {"seconds": round(time.time() - t_ov, 2), "rows": ov["rows"],
                              "live_part": live_part, "part_part": part_part}
            except Exception as _oe:
                ov_refresh = {"error": "%s: %s" % (type(_oe).__name__, str(_oe)[:160])}
                ov_ok = False
        overlap = int(ov["rows"]) if ov_ok else (int(ov["rows"]) if (fast_push_mode and ov.get("rows") is not None) else None)
        value = {
            "scope": "live+archive (고유 분봉 키)",
            "unified_bars": (int(live_bars + archive_bars - overlap) if overlap is not None else None),
            "unified_bars_is_exact": ov_ok,
            "live_bars": int(live_bars),
            "archive_bars": int(archive_bars),
            "overlap_rows": overlap,
            "overlap_checked_at": ov.get("checked_at") if (ov_ok or overlap is not None) else None,
            "overlap_method": ov.get("method") if ov_ok else ("cached_pending_recheck" if overlap is not None else "pending_offline_recheck"),
            "from": _iso_kst(min([s for s in starts if s is not None])),
            "to": _iso_kst(live_max),
            "computed_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
            "history_files": parts,
            "unified_bars_source": ("exact_union(live+parts-overlap)" if ov_ok
                                    else ("cached_overlap_union(live+parts-cached_overlap)" if overlap is not None else "live+parts_without_verified_overlap")),
        }
        if ov_refresh is not None:
            value["overlap_refresh"] = ov_refresh
        try:
            cache["us_history"] = {"at": time.time(), "signature": sig, "value": value}
            cache["us_hist_files"] = file_cache
            tmp = cache_p.with_suffix(".tmp")
            tmp.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, cache_p)
        except Exception:
            pass
        out = dict(value)
        out.update({"cached": False, "age_s": 0.0, "seconds": round(time.time() - t0, 2)})
        return out
    except Exception as exc:
        return {"error": "%s: %s" % (type(exc).__name__, str(exc)[:160]),
                "seconds": round(time.time() - t0, 2)}


def last_good():
    try:
        return json.loads((state_root() / "dashboard_lastgood.json").read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_last_good(markets):
    """성공한 시장만 last-good 으로 갱신한다(다른 시장의 기존 값을 지우지 않는다).

    P120: **원천 DB 실측 봉 수**만 last-good 이 된다. fetch_log 합계·미측정은 저장하지 않는다
    (2026-11-29 20:53 에 KR last-good 에 3,585,670(카운터 잔존값)이 저장됐던 경로를 막는다).
    """
    try:
        cur = last_good()
        stamp = now_kst().strftime("%Y-%m-%dT%H:%M:%S")
        for key, m in markets.items():
            if not m.get("db_ok"):
                continue
            # UP 은 수집기 통계(dashboard_stats.json) 경로를 쓰지만, 봉 수 자체는 원천 DB 실측이므로
            #   db_source 가 collector_stats 여도 last-good 으로 저장한다(예전엔 UP last-good 이
            #   2026-11-25 값에 멈춰 있었다).
            method = str(m.get("candles_1m_method") or "")
            if not method.startswith(("source_max_rowid", "source_rowid_incremental")):
                continue
            if not isinstance(m.get("candles_1m"), int):
                continue
            cur[key] = {
                "candles_1m": m["candles_1m"], "symbols": m["symbols_with_candles"],
                "first_candle_kst": m["candle_from"], "last_candle_kst": m["candle_to"],
                "fetch_ok": m["fetch_ok"], "fetch_rows": m["fetch_rows"],
                "last_fetched_at": m["last_fetched_at"], "captured_at": stamp,
                "method": method,
            }
        tmp = state_root() / "dashboard_lastgood.json.tmp"
        tmp.write_text(json.dumps(cur, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, state_root() / "dashboard_lastgood.json")
    except Exception:
        pass


def log_export_error(name, msg):
    line = "%s\t%s\t%s\n" % (now_kst().strftime("%Y-%m-%d %H:%M:%S"), name, msg)
    try:
        fh = Path(os.environ.get("DASH_EXPORT_LOG") or (WORKSPACE / "research" / "dashboard_export.log"))
        if fh.exists() and fh.stat().st_size > 200_000:
            fh.write_text(fh.read_text(encoding="utf-8")[-100_000:], encoding="utf-8")
        with open(fh, "a", encoding="utf-8") as f:
            f.write(line)
    except Exception:
        pass
    try:
        sys.stderr.write("dashboard_export_error:%s %s\n" % (name, msg))
    except Exception:
        pass


def surge_stats(raw, market):
    items = []
    for s in (raw or {}).get("surges", []) if isinstance(raw, dict) else []:
        jump = s.get("jump_pct_since_prev")
        if jump is None:
            continue
        if market == "upbit":
            symbol, name = s.get("market"), s.get("name")
        elif market == "kr":
            symbol, name = s.get("code"), s.get("name")
        else:
            symbol, name = s.get("symbol"), s.get("symbol")
        items.append(
            {
                "market": market,
                "symbol": symbol,
                "name": name or symbol,
                "detected_at": iso_short(s.get("detected_at")),
                "jump_pct": round(float(jump), 2),
                "prev_price": s.get("prev_price"),
                "price": s.get("cur_price"),
                "day_chg_pct": s.get(
                    "cur_day_chg_pct", s.get("pre_chg_24h")
                ),
            }
        )
    items.sort(key=lambda x: (x["detected_at"] or ""), reverse=True)
    jumps = [i["jump_pct"] for i in items]
    return {
        "total": len(items),
        "ge3_pct": sum(1 for j in jumps if j >= 3.0),
        "ge5_pct": sum(1 for j in jumps if j >= SURGE_MAJOR_PCT),
        "ge10_pct": sum(1 for j in jumps if j >= 10.0),
        "max_jump_pct": round(max(jumps), 2) if jumps else None,
        "last_detected_at": items[0]["detected_at"] if items else None,
        "items": items,
    }


def _cost_basis_label(cm):
    """트랙 손익의 왕복비용 기준을 한 줄로 — 장부에 `cost_model` 이 없으면 설정값이다."""
    if not isinstance(cm, dict) or not cm.get("version"):
        return "설정값(트랙 고정 비용)"
    try:
        prev = float(cm.get("previous_cost_pct") or 0)
    except (TypeError, ValueError):
        prev = 0.0
    return ("실측 왕복비용 — 소급 재계산 %s건 중 거래별 측정 %s건 · 실측중앙값 %.4f%% %s건 (종전 %.2f%%)"
            % (cm.get("n_changed") or ((cm.get("n_measured") or 0) + (cm.get("n_benchmark") or 0)),
               cm.get("n_measured"), float(cm.get("benchmark_pct") or 0.0), cm.get("n_benchmark"), prev))


def forward_stats(raw, market):
    """전진검증 트랙 1개를 게시용으로 요약한다."""
    label, market_key = TRACK_LABELS.get(
        (raw or {}).get("track", ""), ((raw or {}).get("track"), market)
    )
    st = (raw or {}).get("stats", {}) or {}
    closed = (raw or {}).get("closed", []) or []
    n_closed = int(st.get("n_closed", 0) or 0)
    wins = int(st.get("wins", 0) or 0)
    losses = int(st.get("losses", 0) or 0)
    sum_pnl = float(st.get("sum_pnl_pct", 0.0) or 0.0)
    # `closed` also holds no-fill records (never entered): they belong to the
    # 미체결 counter only, not to the trade table.
    settled = [
        tr
        for tr in closed
        if tr.get("status") == "closed" and tr.get("exit_ts")
    ]
    recent = []
    for tr in settled[-RECENT_TRADE_LIMIT:][::-1]:
        recent.append(
            {
                "id": tr.get("id"),
                "symbol": tr.get("symbol"),
                "entry_ts": iso_short(tr.get("entry_ts")),
                "exit_ts": iso_short(tr.get("exit_ts")),
                "entry_price": tr.get("entry_price"),
                "exit_price": tr.get("exit_price"),
                "pnl_pct": round(float(tr.get("pnl_pct", 0.0) or 0.0), 3),
                "exit_reason": tr.get("exit_reason"),
                "hold_sec": tr.get("hold_sec"),
            }
        )
    pending = (raw or {}).get("pending", []) or []
    open_pos = (raw or {}).get("open", []) or []
    pending_detail = [
        {
            "symbol": p.get("symbol"),
            "name": p.get("name"),
            "signal_date": iso_short(p.get("signal_date")),
            "signal_close": p.get("signal_close"),
            "stop": p.get("stop_2_5atr"),
        }
        for p in pending[:MAX_OPEN_DETAIL]
    ]
    open_detail = [
        {
            "symbol": p.get("symbol"),
            "name": p.get("name"),
            "entry_ts": iso_short(p.get("entry_ts")),
            "entry_price": p.get("entry_price"),
            "exit_target": p.get("exit_date") or p.get("exit_target_est"),
            "f5": p.get("f5"),
        }
        for p in open_pos[:MAX_OPEN_DETAIL]
    ]
    return {
        "track": (raw or {}).get("track"),
        "label": label,
        "market": market_key,
        "strategy": ((raw or {}).get("pending") or [{}])[0].get("strategy")
        or ((raw or {}).get("open") or [{}])[0].get("strategy")
        or TRACK_STRATEGY.get(
            (raw or {}).get("track"), "S1"),
        "started_at": iso_short((raw or {}).get("forward_started_at")),
        "last_run_at": iso_short((raw or {}).get("last_run_at")),
        "run_count": (raw or {}).get("run_count"),
        "signals": int(st.get("signals_detected", 0) or 0),
        "entries": int(st.get("entries", 0) or 0),
        "no_fill": int(st.get("no_fill", 0) or 0),
        "closed": n_closed,
        "wins": wins,
        "losses": losses,
        "win_rate": round(wins / n_closed * 100, 1) if n_closed else None,
        "avg_pnl_pct": round(sum_pnl / n_closed, 3) if n_closed else None,
        "sum_pnl_pct": round(sum_pnl, 3),
        "pending": len(pending),
        "open": len(open_pos),
        "period": (raw or {}).get("period") or "intraday",
        "signal_label": "후보" if ((raw or {}).get("period") == "daily") else "신호",
        "hold_days": ((raw or {}).get("rule") or {}).get("hold_days"),
        "open_detail": open_detail,
        "pending_detail": pending_detail,
        "pending_symbols": [p.get("symbol") for p in pending[:5]],
        "open_symbols": [p.get("symbol") for p in open_pos[:5]],
        "exit_reasons": st.get("exit_reasons", {}) or {},
        "recent_trades": recent,
        "last_scan": (raw or {}).get("last_scan"),
        # 31차 P0-3: 초기화 재생·복구 백필 등 **전진 성과에서 뺀 버킷**을 숨기지 않는다.
        "buckets": st.get("buckets"),
        "prospective": st.get("prospective"),
        "ledger_version": (raw or {}).get("ledger_version"),
        # P122(D4): 이 트랙의 손익이 **어떤 왕복비용 기준**인지 함께 게시한다(GEN3 = 실측).
        "cost_model": st.get("cost_model"),
        "pnl_cost_basis": _cost_basis_label(st.get("cost_model")),
    }


def recommendation_block(workspace=WORKSPACE):
    """88차 트랙C 6항: 추천의 다섯 축(과거 재생 등급/실시간 연구 등급/발송 자격/발송 잠금/텔레그램 수락).

    공개 안전: 집계 수치와 축 상태만 싣는다(내부 경로·전략 임계값·종목별 사유는 싣지 않는다).
    rec_daily_status.json 이 없거나 실패하면 **미측정**으로 두고 지어내지 않는다.
    """
    path = workspace / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_daily_status.json"
    raw = read_json(path)
    if not raw:
        return {"available": False, "reason": "rec_daily_status.json 없음/읽기 실패", "at": None}
    axes = raw.get("five_axes") or {}
    mk = axes.get("markets") or {}
    out_mk = {}
    for code in ("UP", "KR", "US"):
        g = mk.get(code) or {}
        bf = g.get("backfill") or {}
        rt = g.get("realtime_research") or {}
        el = g.get("dispatch_eligibility") or {}
        lk = g.get("dispatch_lock") or {}
        tg = g.get("telegram_acceptance") or {}
        out_mk[code] = {
            "backfill_grade": {"n": bf.get("n"), "tiers": bf.get("tiers") or {},
                               "dispatch_eligible": 0,
                               "note": "과거 재생 등급 — 실시간 자격·발송 대상 아님"},
            "realtime_research_grade": {"n": rt.get("n"), "tiers": rt.get("tiers") or {},
                                        "note": "전략 단위 연구 등급 — 발송 자격과 같지 않음"},
            "dispatch_eligibility": {"n": el.get("n"), "reason": el.get("reason")},
            "dispatch_lock": {"locked": lk.get("locked"), "reasons": lk.get("reasons") or [],
                              "send_mode": lk.get("send_mode")},
            "telegram_acceptance": {"accepted": tg.get("accepted"), "confirmed": tg.get("confirmed"),
                                    "message_ids": tg.get("message_ids")},
        }
    return {
        "available": True,
        "at": raw.get("at"),
        "markets": out_mk,
        "totals": axes.get("totals") or {},
        "note": ("다섯 축은 서로 다른 값이다. 과거 재생/실시간 연구 등급은 전략 등급이고, 발송 자격은 후보 단위 "
                 "게이트, 발송 잠금은 전역 스위치, 텔레그램 수락은 서버 접수 기록이다. 실제 매매·주문 아님."),
    }


def _micro_stats(state_dir):
    """업비트 마이크로구조 수집 현황(5분 1행). 요약 JSON 이 없으면 None — 0으로 덮지 않는다."""
    raw = read_json(Path(state_dir) / "upbit_micro_stats.json")
    if not isinstance(raw, dict):
        return None
    last = raw.get("last_run") or {}
    return {
        "db": raw.get("db"),
        "rows_total": raw.get("rows_total"),
        "db_bytes": raw.get("db_bytes"),
        "first_bucket_kst": raw.get("first_bucket_kst"),
        "last_bucket_kst": raw.get("last_bucket_kst"),
        "market_count": last.get("n_ob"),
        "tick_markets": last.get("n_tick_ok"),
        "tick_targets": last.get("top_n"),
        "tick_window_s": last.get("tick_window_s"),
        "last_elapsed_s": last.get("elapsed_s"),
        "last_budget_hit": last.get("budget_hit"),
        "generated_at": iso_short(raw.get("generated_at")),
        "note": ("5분 1행. 호가(전종목)+체결강도(당일 거래대금 상위 100, 300초 창). "
                 "upbit_1m.db 와 분리된 별도 DB, 30일 보관."),
    }


def build_status(workspace=WORKSPACE):
    generated = now_kst()
    markets = {}
    surges = {}
    # 2026-11-28 (97차 0031 C): 3시장 분석 종목 수 — 파일 1개 읽기(추가 DB 조회 0).
    scan_cov = scan_coverage_block(workspace)
    for key, cfg in PIPELINES.items():
        state = workspace / cfg["state"]
        db = db_stats(state / cfg["db"], cfg["sym_col"], stats_path=state / "dashboard_stats.json",
                      cache_key=key)
        cursor = read_json(state / "collector_cursor.json") or {}
        surge = surge_stats(read_json(state / "surge_patterns.json"), key)
        markets[key] = {
            "key": key,
            "label": cfg["label"],
            "short": cfg["short"],
            # fetch_log keeps one row per watched symbol: the widest truth we have
            "universe": db["fetch_rows"] or cursor.get("universe_size"),
            "collect_cycles": cursor.get("total_cycles", cursor.get("next_idx")),
            "collector_last_run_at": iso_short(cursor.get("last_run_at")),
            "collector_errors": cursor.get("last_batch_errors"),
            "symbols_with_candles": db["symbols"],
            "candles_1m": db["candles_1m"],
            "candle_from": db["first_candle_kst"],
            "candle_to": db["last_candle_kst"],
            # P122(D1): 이 값이 **어느 경로로 나왔는지**(measured_max_ts·index_ts_desc·rowid_tail)와
            #   bar_receipts 로 본 '실제로 받아 둔 최신 봉'을 함께 싱는다. 둘이 벌어지면 표시 오류가 아니라 수집 지연이다.
            "candle_to_source": ((db.get("audit") or {}).get("bars_actual") or {}).get("window_last_source"),
            "candle_latest_received": ((db.get("audit") or {}).get("bars_actual") or {}).get("latest_received"),
            "db_ok": db["available"],
            "db_source": db.get("source"),
            "fetch_ok": db["fetch_ok"],
            "fetch_rows": db["fetch_rows"],
            "last_fetched_at": db["last_fetched_at"],
            # P0-7: 봉 수 정의(COUNT(*) vs SUM(candles_saved))와 둘의 차이를 함께 싣는다.
            "candles_1m_query": db.get("candles_1m_query"),
            "candles_1m_saved": db.get("candles_1m_saved"),
            "candles_1m_actual": db.get("candles_1m_actual"),
            "candle_count_delta": db.get("candle_count_delta"),
            # 97차 0031 B: 봉 수 정의·카운터 기준시각·절체 전 잔존 사유(오독 방지).
            "candles_1m_method": db.get("candles_1m_method"),
            "candles_1m_measured_at": db.get("candles_1m_measured_at"),
            "candles_1m_verified_at": db.get("candles_1m_verified_at"),
            "candles_1m_stale": db.get("candles_1m_stale"),
            "candles_1m_saved_source": db.get("candles_1m_saved_source"),
            # P120: 봉 수가 어느 파일의 어떤 방법으로 나왔는지 값과 함께 싣는다(20:21 감사 1번).
            "bars_source": (db.get("audit") or {}).get("bars_source"),
            "candles_1m_definition": (
                "원천 DB 고유 행 수(MAX(rowid) — 04:00 COUNT(*)=MAX(rowid) 0오차 확인)"
                if str(db.get("candles_1m_method") or "").startswith("source_max_rowid")
                else ("원천 DB 고유 행 수(증분 COUNT)"
                      if str(db.get("candles_1m_method") or "").startswith("source_rowid")
                      else ("수집기 통계/직전 정상값/복제본 — 원천 DB 실측 아님(%s)"
                            % (db.get("candles_1m_method") or "미측정")))),
            "candles_1m_saved_note": db.get("candles_1m_saved_note"),
            "counter_as_of": db.get("counter_as_of"),
            "counter_stale": db.get("counter_stale"),
            "candle_count_delta_reason": db.get("candle_count_delta_reason"),
            # 97차 0031 C: 이 시장의 '지금 분석 중인 종목 수'(scan_coverage 집계).
            "scan_coverage": (scan_cov.get("markets") or {}).get(key),
            "audit": db.get("audit"),
            "surges": {k: v for k, v in surge.items() if k != "items"},
        }
        # 2026-11-27 P99: 업비트 마이크로구조(호가 불균형·체결강도) 수집 현황.
        #   수집기(📈-업비트-모의투자-분석/micro_collect.py)가 남기는 요약 파일 **1개만** 읽는다
        #   (DB 재조회·COUNT 0 → 대시보드 푸시 25초 예산에 영향 없음). 별도 DB(state/upbit_micro.db).
        if key == "upbit":
            _micro = _micro_stats(state)
            if _micro:
                markets[key]["micro"] = _micro
        # 85차 트랙B: US 는 라이브 보관량과 통합(라이브+아카이브) 수치를 **구분해서** 싣는다.
        if key == "us":
            markets[key]["candles_1m_scope"] = "live_retention"
            markets[key]["candles_1m_scope_note"] = (
                "candles_1m 은 라이브 DB 보관량이다(11-24 절체로 최근 3세션+최신 봉만). "
                "전체 이력은 history.unified_bars 를 보라 — 고정값이 아니라 계산 시각과 함께 계산한 값이다.")
            markets[key]["history"] = us_history_stats(
                state / cfg["db"], live_bars=db.get("candles_1m_actual") or db["candles_1m"],
                live_min=_kst_to_epoch(db.get("first_candle_kst")),
                live_max=_kst_to_epoch(db.get("last_candle_kst")))
        # 27차 P0-A: 실패 사유·stale 표시를 숨기지 않고 그대로 싱는다(0건으로 덮어쓰지 않는다).
        if db.get("error"):
            markets[key]["db_error"] = db["error"]
        if db.get("stale"):
            markets[key]["db_stale"] = True
            markets[key]["db_stale_since"] = db.get("stale_since")
        surges[key] = surge["items"]

    tracks = []
    for key, cfg in PIPELINES.items():
        names = ["forward_trades.json"] + list(cfg.get("extra_forward") or [])
        dirs = [workspace / cfg["state"]] + [workspace / rel for rel in (cfg.get("forward_states") or [])]
        found = {}
        for folder in dirs:
            for name in names:
                raw, src = read_forward_json(folder / name)
                if not raw:
                    continue
                stats = forward_stats(raw, key)
                if src and src != "state":
                    stats["ledger_source"] = src
                    stats["ledger_note"] = ("state 파일을 읽지 못해 직전 정상본(.lastgood)으로 게시 — "
                                            "건수는 그 시점 값")
                prev = found.get(stats["track"])
                # 같은 트랙이 여러 폴더에 있으면 최근에 갱신된 장부를 쓴다(분리 이전 백업 대비).
                if prev is None or str(stats.get("last_run_at") or "") >= str(prev.get("last_run_at") or ""):
                    found[stats["track"]] = stats
        tracks.extend(found.values())
    order = {"US_WAVE_RANK": 0, "US_GEN16": 1, "KR_VCP": 2, "KR_S16": 3, "UP_ZVOL_GATE": 4,
             "UPBIT_GEN3": 5, "UPBIT_GEN2": 6}
    tracks.sort(key=lambda t: order.get(t["track"], 9))

    recent = []
    for key, items in surges.items():
        recent.extend(items[:8])
    recent.sort(key=lambda x: (x["detected_at"] or ""), reverse=True)
    recent = recent[:RECENT_SURGE_LIMIT]

    # P120: 합계는 **실측된 시장만** 더한다(미측정 시장을 0 이나 카운터로 채우지 않는다).
    _bars_by_market = {k: m.get("candles_1m") for k, m in markets.items()}
    _measured_bars = {k: v for k, v in _bars_by_market.items() if isinstance(v, int)}
    totals = {
        "symbols": sum(m["symbols_with_candles"] for m in markets.values()),
        "candles_1m": (sum(_measured_bars.values()) if len(_measured_bars) == len(markets) else sum(_measured_bars.values())),
        "candles_1m_by_market": _bars_by_market,
        "candles_1m_markets_measured": "%d/%d" % (len(_measured_bars), len(markets)),
        "candles_1m_complete": (len(_measured_bars) == len(markets)),
        "surges_ge5": sum(m["surges"]["ge5_pct"] for m in markets.values()),
        "forward_closed": sum(t["closed"] for t in tracks),
        "forward_wins": sum(t["wins"] for t in tracks),
        "forward_signals": sum(t["signals"] for t in tracks),
    }
    # 32차 P0-3: 이 문서의 totals 는 **같은 tracks 배열의 합**이므로 정의상 완전 일치한다.
    # (monitor/latest.json 처럼 research 캐시와 장부를 섞는 문서와 구분하기 위해 출처를 명시한다.)
    totals["totals_source"] = "export_dashboard_json:forward_tracks(단일 스냅숏)"
    # 85차 트랙B: 합계의 봉 수는 **라이브 보관량**이다(시장별 정의를 섞지 않도록 명시).
    totals["candles_1m_scope"] = "live_retention"
    totals["candles_1m_note"] = "시장별 라이브 DB 보관량 합계. US 통합(라이브+아카이브)은 markets.us.history.unified_bars."
    # 97차 0031 A·B / P120: 합계에 섮인 정의를 밝힌다(이제 봉 수는 전부 원천 DB 행 수다).
    _q = {k: str((m.get("candles_1m_query") or "")) for k, m in markets.items()}
    _m = {k: str((m.get("candles_1m_method") or "")) for k, m in markets.items()}
    _n_src = sum(1 for x in _m.values() if x.startswith(("source_max_rowid", "source_rowid")))
    totals["candles_1m_query_by_market"] = _q
    totals["candles_1m_method_by_market"] = _m
    totals["candles_1m_definition"] = (
        "시장별 원천 DB 고유 행 수(MAX(rowid) — 04:00 COUNT(*)=MAX(rowid) 0오차 확인) 합계"
        if _n_src == len(_m)
        else "시장별 원천 DB 행 수 측정 %d/%d 시장 — markets.*.bars_source 참조" % (_n_src, len(_m)))
    # 97차 0031 C: '실제 분석 종목 수' 합계와 출처 시각 — 종전에는 이 칸 자체가 없었다(감사 3번).
    totals["analyzed_symbols"] = dict(
        scan_cov.get("totals") or {},
        as_of=scan_cov.get("as_of"), stale=scan_cov.get("stale"),
        source_kind=scan_cov.get("source_kind"), available=scan_cov.get("available"),
        definition=scan_cov.get("definition"))
    _ush = (markets.get("us") or {}).get("history") or {}
    if isinstance(_ush.get("unified_bars"), int):
        totals["us_unified_candles_1m"] = _ush["unified_bars"]
        totals["us_unified_computed_at"] = _ush.get("computed_at")
    totals["forward_tracks_closed_sum"] = totals["forward_closed"]
    totals["forward_totals_exact_match"] = True
    totals["consistency_mode"] = "single_snapshot"

    # last-good 장부는 성공한 시장만 갱신한다.
    save_last_good(markets)

    return {
        "schema": 2,
        "generated_at": generated.isoformat(timespec="seconds"),
        "generated_at_display": generated.strftime("%Y-%m-%d %H:%M:%S KST"),
        "note": "Public market-only snapshot. No personal data.",
        "totals": totals,
        "markets": markets,
        "scan_coverage": scan_cov,
        "forward_tracks": tracks,
        "recommendations": recommendation_block(workspace),
        "recent_surges": recent,
        "surge_major_pct": SURGE_MAJOR_PCT,
    }


def measure_window(workspace=WORKSPACE, timeout=120):
    """`--measure-window` — 첫 봉(MIN(ts_utc))을 **정확히** 재서 캐시에 박는다(오프라인, 시장당 10~20초).

    봉 수(MAX(rowid)) 측정은 5분 경로에서 O(1)이지만 `MIN(ts_utc)` 는 인덱스가 ts 단독이 아니라
    전 구간 스캔이다(실측 18초). append-only DB 에서 첫 봉은 바뀌지 않으므로 한 번만 재면 된다.
    """
    cache_p = state_root() / "candle_bars_cache.json"
    try:
        cache = json.loads(cache_p.read_text(encoding="utf-8"))
        if not isinstance(cache, dict):
            cache = {}
    except Exception:
        cache = {}
    rows = []
    for key, cfg in PIPELINES.items():
        db = workspace / cfg["state"] / cfg["db"]
        rec = cache.get(db.stem) or {}
        t0 = time.time()
        try:
            con = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=timeout)
            con.execute("PRAGMA busy_timeout=%d" % (timeout * 1000))
            try:
                mn, mx = con.execute("SELECT MIN(ts_utc), MAX(ts_utc) FROM candles_1m").fetchone()
            finally:
                con.close()
            first = _iso_ts(mn)
            rec.update({"first": first, "first_exact": True, "first_at": time.time(),
                        "last": _iso_ts(mx), "last_exact": _iso_ts(mx),
                        "last_exact_at": time.time(), "at": rec.get("at") or time.time()})
            cache[db.stem] = rec
            rows.append({"market": key, "first": first, "last": _iso_ts(mx),
                         "seconds": round(time.time() - t0, 2)})
        except Exception as exc:
            rows.append({"market": key, "error": "%s: %s" % (type(exc).__name__, str(exc)[:120]),
                         "seconds": round(time.time() - t0, 2)})
    try:
        tmp = cache_p.with_suffix(".tmp")
        tmp.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, cache_p)
    except Exception:
        pass
    return rows


def verify_bars(status=None, workspace=WORKSPACE):
    """`--verify-bars` — 게시 봉 수와 **원천 DB COUNT(*) 기반 행 수**를 오프라인에서 정확히 대조한다.

    COUNT(*) 는 시장당 10~37초(전체 ~60초)다 — 5분 푸시 경로에서는 쓰지 않고 여기서만 쓴다.
    반환: (ok, rows). 각 row = {market, published, count_exact, rowid_max, rowid_min, diff, seconds,
                               method, verified_at, equal}
    """
    st = status if status is not None else build_status(workspace)
    rows = []
    ok = True
    for key, cfg in PIPELINES.items():
        m = (st.get("markets") or {}).get(key) or {}
        db = workspace / cfg["state"] / cfg["db"]
        t0 = time.time()
        err = None
        count = mn = mx = None
        try:
            con = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=30)
            try:
                count = int(con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0])
                mn, mx = con.execute("SELECT MIN(rowid), MAX(rowid) FROM candles_1m").fetchone()
            finally:
                con.close()
        except Exception as exc:
            err = "%s: %s" % (type(exc).__name__, str(exc)[:120])
        secs = round(time.time() - t0, 2)
        published = m.get("candles_1m")
        same = isinstance(published, int) and count is not None and int(published) == count
        ok = ok and same
        bs = m.get("bars_source") or {}
        rows.append({"market": key, "published": published, "count_exact": count,
                     "diff": ((int(published) - count) if isinstance(published, int) and count is not None else None),
                     "rowid_max": int(mx) if mx is not None else None,
                     "rowid_min": int(mn) if mn is not None else None,
                     "rowid_equals_count": (int(mx) == count if (mx is not None and count is not None) else None),
                     "method": m.get("candles_1m_method"),
                     "read_file": bs.get("file"), "read_mode": bs.get("read_mode"),
                     "verified_at": bs.get("verified", {}).get("verified_at") if bs.get("verified") else None,
                     "count_seconds": secs, "same": same, "error": err})
    return ok, rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--out",
        default=str(WORKSPACE / "dashboard-repo" / "data" / "status.json"),
    )
    ap.add_argument("--pretty", action="store_true")
    ap.add_argument("--dry-run", action="store_true",
                    help="status.json 을 쓰지 않고 봉 수 요약만 출력한다(검증·감사용)")
    ap.add_argument("--measure-window", action="store_true",
                    help="오프라인: 첫 봉(MIN(ts_utc))을 정확히 재서 캐시에 박는다(시장당 10~20초)")
    ap.add_argument("--verify-bars", action="store_true",
                    help="오프라인: 게시 봉 수 vs 원천 DB COUNT(*) 대조(시장당 10~37초)")
    args = ap.parse_args()

    if args.measure_window:
        for r in measure_window():
            print("[%s] first=%s last=%s %s%s" % (r["market"], r.get("first"), r.get("last"),
                                                 "" if "error" not in r else "error=" + r["error"],
                                                 " (%ss)" % r.get("seconds")))
        print("MEASURE_WINDOW done")
        return 0

    if args.verify_bars:
        ok, rows = verify_bars()
        for r in rows:
            print("[%s] published=%s count_exact=%s diff=%s rowid_max=%s rowid_min=%s "
                  "method=%s file=%s mode=%s verified_at=%s count_%ss %s"
                  % (r["market"], r["published"], r["count_exact"], r["diff"],
                     r["rowid_max"], r["rowid_min"], r["method"], r["read_file"],
                     r["read_mode"], r["verified_at"], r["count_seconds"],
                     "PASS" if r["same"] else "FAIL"))
        print("VERIFY_BARS %s" % ("PASS" if ok else "FAIL"))
        return 0 if ok else 2

    status = build_status()
    if args.dry_run:
        for k, m in (status.get("markets") or {}).items():
            bs = m.get("bars_source") or {}
            print("[%s] candles_1m=%s method=%s file=%s mode=%s rowid_max=%s verified=%s "
                  "saved(fetch_log)=%s delta=%s seconds=%s"
                  % (k, m.get("candles_1m"), m.get("candles_1m_method"), bs.get("file"),
                     bs.get("read_mode"), bs.get("rowid_max"),
                     (bs.get("verified") or {}).get("verified_at"),
                     m.get("candles_1m_saved"), m.get("candle_count_delta"), bs.get("seconds")))
        print("totals.candles_1m=%s (%s markets) "
              % ((status.get("totals") or {}).get("candles_1m"),
                 (status.get("totals") or {}).get("candles_1m_markets_measured")))
        print("DRY_RUN ok (no file written)")
        return 0
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(".json.tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(
            status,
            fh,
            ensure_ascii=False,
            indent=2 if args.pretty else None,
            separators=None if args.pretty else (",", ":"),
        )
        fh.write("\n")
    os.replace(tmp, out)
    print("wrote %s (%d bytes)" % (out, out.stat().st_size))
    return 0


if __name__ == "__main__":
    sys.exit(main())
