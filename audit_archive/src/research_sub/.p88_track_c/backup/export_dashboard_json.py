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


def _bars_count(db_path, sym_col):
    """실제 저장 봉 수(COUNT(*)) — fetch_log.candles_saved 와 정의가 다르다(P0-7).

    candles_saved 는 수집기가 '받았다'고 센 누적 카운터이고, candles_1m 은 PK 로 중복 제거된
    실제 행이다. 2026-11-20 19:45 스냅숏(COUNT(*))과 19:55 monitor(latest) 가 이 둘을 섞어
    총 24,480봉 차이가 났다. 이제 상태에는 **두 수치를 함께** 싣는다.
    """
    t0 = time.time()
    db_path = _reader_path(db_path)
    # 5분 파이프라인 부담 완화: 실측 봉 수는 4분 캐시한다(값이 급변하지 않고, COUNT(*)는 시장당 2초).
    cache_p = state_root() / "candle_bars_cache.json"
    try:
        cache = json.loads(cache_p.read_text(encoding="utf-8"))
    except Exception:
        cache = {}
    key = db_path.stem
    hit = cache.get(key) or {}
    # 30차: 4분 → 30분. COUNT(*) 는 콜드 캐시에서 시장당 20~50초(실측: build_status 53초)라
    #   5분 푸시(20초 예산)에서 매번 다시 세면 푸시가 통째로 타임아웃된다(21:50·22:00·22:05 dash=124).
    if hit.get("at") and (time.time() - float(hit["at"])) < 1800 and hit.get("bars"):
        return dict(hit, cached=True, age_s=round(time.time() - float(hit["at"]), 1),
                    seconds=round(time.time() - t0, 2))
    try:
        import safe_ro, threading
        snap = state_root() / "db_snapshots"
        # 대시보드는 5분 창이 짧다 → 스냅숏 복사(240MB)는 하지 않는다. 실패하면 수집기 통계로 폴백.
        conn, info = safe_ro.open_ro(db_path, timeout=1.0, snap_dir=None,
                                     health_path=state_root() / "db_read_health.json",
                                     label=db_path.stem)
        timer = threading.Timer(2.5, conn.interrupt)
        timer.daemon = True
        timer.start()
        try:
            # 푸시 예산 보호: OP_Count(COUNT(*))는 progress_handler 를 안 타므로 Timer+interrupt 로 2.5초에서 끊는다.
            deadline = time.monotonic() + 2.5

            def _watch():
                return 1 if time.monotonic() > deadline else 0
            conn.set_progress_handler(_watch, 20000)
            try:
                n = conn.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
                syms = conn.execute("SELECT COUNT(DISTINCT %s) FROM candles_1m" % sym_col).fetchone()[0]
                span = conn.execute("SELECT MIN(ts_utc), MAX(ts_utc) FROM candles_1m").fetchone()
            finally:
                conn.set_progress_handler(None, 0)
        finally:
            timer.cancel()
            conn.close()
        def _iso(v):
            # UP 은 ts_utc 가 ISO 문자열(UTC)이다 → KST 로 바꿔 표기한다(시각 오해 방지).
            if v is None:
                return None
            if isinstance(v, str):
                try:
                    dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    return dt.astimezone(KST).strftime("%Y-%m-%dT%H:%M:%S")
                except Exception:
                    return v[:19]
            return datetime.fromtimestamp(int(v), KST).strftime("%Y-%m-%dT%H:%M:%S")
        res = {"bars": int(n), "sym_bars": int(syms), "first": _iso(span[0]),
               "last": _iso(span[1]), "mode": info.get("mode"),
               "seconds": round(time.time() - t0, 2)}
        try:
            cache[key] = dict(res, at=time.time())
            tmp = cache_p.with_suffix(".tmp")
            tmp.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, cache_p)
        except Exception:
            pass
        return res
    except Exception as exc:
        return {"error": "%s: %s" % (type(exc).__name__, str(exc)[:160]),
                "seconds": round(time.time() - t0, 2)}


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
        "candles_1m": 0,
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
    actual = _bars_count(db_path, sym_col) if read_path.exists() else {"error": "db_missing"}
    audit["bars_actual"] = actual
    if stats_path is not None:
        st = _stats_file(stats_path)
        if st:
            out.update(st)
            cnt_saved = int(st.get("candles_1m") or 0)
            out.update(available=True, source="collector_stats",
                       candles_1m_saved=cnt_saved, candles_1m_query="SUM(fetch_log.candles_saved)",
                       candles_1m_actual=(actual.get("bars") if "bars" in actual else None),
                       candle_count_delta=((actual["bars"] - cnt_saved)
                                           if "bars" in actual else None),
                       audit=audit)
            if "bars" in actual and actual["bars"] > 0:
                out["candles_1m"] = int(actual["bars"])
                out["symbols"] = int(actual.get("sym_bars") or out.get("symbols") or 0)
                if actual.get("last"):
                    out["last_candle_kst"] = actual["last"]
                if actual.get("first"):
                    out["first_candle_kst"] = actual["first"]
                out["candles_1m_query"] = "COUNT(*)"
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
                    "candles_1m": int(actual.get("bars") if "bars" in actual else total),
                    "candles_1m_saved": int(total),
                    "candles_1m_actual": (int(actual["bars"]) if "bars" in actual else None),
                    "candles_1m_query": ("COUNT(*)" if "bars" in actual
                                         else "SUM(fetch_log.candles_saved)"),
                    "candle_count_delta": (int(actual["bars"] - total)
                                           if "bars" in actual else None),
                    "symbols": int(actual.get("sym_bars") or syms),
                    "first_candle_kst": (actual.get("first") or first),
                    "last_candle_kst": (actual.get("last") or last),
                    "fetch_ok": int(ok),
                    "fetch_rows": int(rows),
                    "last_fetched_at": iso_short(fetched),
                    "source": "db_read",
                    "audit": audit,
                }
            )
            return out
        except Exception as exc:  # 잠금·반쯤 쓰인 db — 페이지를 멈추지 않되 사유를 남긴다
            last_exc = exc
            if attempt == 0:
                time.sleep(0.3)
    out["error"] = "%s: %s" % (type(last_exc).__name__, str(last_exc)[:160])
    log_export_error(db_path.name, out["error"])
    good = last_good().get(cache_key or db_path.parent.name)
    if good:
        out.update({k: good.get(k) for k in ("candles_1m", "symbols", "first_candle_kst",
                                            "last_candle_kst", "fetch_ok", "fetch_rows",
                                            "last_fetched_at")})
        out["stale"] = True
        out["stale_since"] = good.get("captured_at")
        out["source"] = "last_good"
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
        value = {
            "scope": "live+archive (고유 분봉 키)",
            "unified_bars": int(live_bars + archive_bars - (overlap or 0)),
            "unified_bars_is_exact": ov_ok,
            "live_bars": int(live_bars),
            "archive_bars": int(archive_bars),
            "overlap_rows": overlap,
            "overlap_checked_at": ov.get("checked_at") if ov_ok else None,
            "overlap_method": ov.get("method") if ov_ok else "pending_offline_recheck",
            "from": _iso_kst(min([s for s in starts if s is not None])),
            "to": _iso_kst(live_max),
            "computed_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
            "history_files": parts,
        }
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
    """성공한 시장만 last-good 으로 갱신한다(다른 시장의 기존 값을 지우지 않는다)."""
    try:
        cur = last_good()
        stamp = now_kst().strftime("%Y-%m-%dT%H:%M:%S")
        for key, m in markets.items():
            if not m.get("db_ok") or m.get("db_source") != "db_read":
                continue
            cur[key] = {
                "candles_1m": m["candles_1m"], "symbols": m["symbols_with_candles"],
                "first_candle_kst": m["candle_from"], "last_candle_kst": m["candle_to"],
                "fetch_ok": m["fetch_ok"], "fetch_rows": m["fetch_rows"],
                "last_fetched_at": m["last_fetched_at"], "captured_at": stamp,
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


def forward_stats(raw, market):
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
    }


def build_status(workspace=WORKSPACE):
    generated = now_kst()
    markets = {}
    surges = {}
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
            "audit": db.get("audit"),
            "surges": {k: v for k, v in surge.items() if k != "items"},
        }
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
                raw = read_json(folder / name)
                if not raw:
                    continue
                stats = forward_stats(raw, key)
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

    totals = {
        "symbols": sum(m["symbols_with_candles"] for m in markets.values()),
        "candles_1m": sum(m["candles_1m"] for m in markets.values()),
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
        "forward_tracks": tracks,
        "recent_surges": recent,
        "surge_major_pct": SURGE_MAJOR_PCT,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--out",
        default=str(WORKSPACE / "dashboard-repo" / "data" / "status.json"),
    )
    ap.add_argument("--pretty", action="store_true")
    args = ap.parse_args()

    status = build_status()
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
