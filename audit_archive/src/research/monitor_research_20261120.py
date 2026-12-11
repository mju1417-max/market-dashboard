#!/usr/bin/env python3
"""research/monitor_research_20261120.py — monitor/latest.json 의 `research` 3시장 문서 (schema 3).

제31차 P0-1·P0-2 (2026-11-20)
  · `shadow_signals_measured` 가 **전진검증 장부 합계**(UP 379 · KR 306 · US 14 = 699)와
    똑같던 혼용을 없앴다. 이제 둘은 이름도 분모도 다른 필드다.
      - 전진검증(실시간 가상 체결): `forward_signals_observed` · `forward_closed` · `forward_tracks`
      - 연구 Shadow(프리레그istered, 60분 +5% 라벨): `research_shadow_*` · `shadow_labelled` ·
        `shadow_tp` · `shadow_fp` · `shadow_censored` · `latency_exact_count`
  · `candidate_count` 혼용(원시 후보 행 vs 가설 vs 동결)을 3시장 공통 스키마로 분리했다.
      `raw_lab_candidate_rows` · `hypotheses_tested` · `dev_pass` · `val_pass` ·
      `frozen_candidate_count` · `prospective_shadow_registered` · `rejected_count`
      + `data_cutoff` · `protocol_version` · `generation_id` · `experiment_sha`
  · 규약: **null = 미측정(모르는 값)**, **0 = 실제로 측정된 0**. 사유는 `status_fields`/`denominators`.

이전(29차 P0-7) 필드(data_cutoff·candle_count·research_status·lab·daily_tracks 등)는 그대로 둔다.
모든 값은 실제 파일·DB 에서 읽고, 공개 저장소에 올라가므로 절대경로·비밀·개인정보는 넣지 않는다
(파일명·해시 접두어만).
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("/workspace")
RES = WS / "research"
SA = WS / "scheduled-actions"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RES))
import safe_ro  # noqa: E402
import sqlite_diag as SD  # noqa: E402  (41차 P1-A: 조회 실패 진단 묶음)

SCHEMA_VERSION = 3
PROTOCOL_FILE = RES / "eval_protocol_frozen_20261120.json"

DBS = {
    "upbit": SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "kr": SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "us": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}
SYMCOL = {"upbit": "market", "kr": "symbol", "us": "symbol"}
UP_LEDGER = SA / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
KR_DAILY = SA / "🇰🇷-한국장-일간-재탐색" / "state"
FT_STATE = {
    "upbit": [
        ("UPBIT_GEN3", SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json"),
        ("UP_ZVOL_GATE", SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_zvol.json"),
        ("UPBIT_GEN2", SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen2.json"),
    ],
    "kr": [
        ("KR_S16", SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json"),
        ("KR_VCP", SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_vcp.json"),
        ("KR_S3", SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades.json"),
    ],
    "us": [
        ("US_GEN16", SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_gen16.json"),
        ("US_WAVE", SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_wave.json"),
    ],
}
LAB = {"kr": RES / "strategy_lab_KR.json", "us": RES / "strategy_lab_US.json",
       "upbit": RES / "strategy_lab_UP.json"}
LAB_STATE = {"kr": KR_DAILY / "strategy_lab_KR.json"}
MARKET_CODE = {"upbit": "UP", "kr": "KR", "us": "US"}


def now():
    return datetime.now(KST)


def iso(dt=None):
    return (dt or now()).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def code_sha(*paths):
    h = hashlib.sha1()
    for p in paths:
        try:
            h.update(Path(p).read_bytes())
        except Exception:
            h.update(b"missing")
    return h.hexdigest()[:12]


def protocol():
    d = load(PROTOCOL_FILE) or {}
    return {"version": d.get("version"), "hash": d.get("hash"), "frozen_at": d.get("frozen_at")}


STATS_FILES = {"upbit": SA / "📈-업비트-모의투자-분석" / "state" / "dashboard_stats.json"}


def _collector_stats(mkt, max_age_s: float = 1800.0):
    """수집기가 자기 state/ 에 남긴 통계(있으면 DB 전체 스캔을 피한다). 30분 이내만 믿는다."""
    p = STATS_FILES.get(mkt)
    if not p:
        return None
    try:
        if time.time() - p.stat().st_mtime > max_age_s:
            return None
        d = json.loads(p.read_text(encoding="utf-8"))
        if not d or int(d.get("candles_1m") or 0) <= 0:
            return None
        return d
    except Exception:
        return None


# ── 93차(2026-11-27) 봉 수 측정 방식 ────────────────────────────────────────────
#  실측: `SELECT COUNT(*) FROM candles_1m` 은 KR 11.5초 · US 15~25초 · UP 40~67초가 걸렸다
#  (1분봉 DB 가 300~420MB 로 커진 뒤). check.sh ⓪ 의 research 갱신 예산은 timeout 18초라
#  09:20 KST 부터 매 회차 rc=124 로 잘렸고, 캐시가 09:00:20 에 멈춰 45분(2,722초)까지 낡았다.
#  MAX(rowid) 는 B-tree 마지막 페이지 조회라 0.00~0.02초이고, **행 삭제가 없으면 COUNT(*)와
#  정확히 같다**(2026-11-27 10:38 실측: UP 2,426,389 · KR 3,104,782 · US 1,996,960 모두 일치).
#  그래서 기본값은 rowid_max 로 두고, 일치 확인은 `--verify-counts`(오프라인, 긴 예산)가
#  state 파일에 남긴다 — 확인 시각·당시 rowid 를 게시물에 함께 싣고, 확인된 rowid 와 현재
#  rowid 가 같으면 그때의 exact 값을 쓴다.
DBFACTS_VERIFY_TTL_S = float(os.environ.get("MR_DBFACTS_VERIFY_TTL_S", "86400"))


def _dbfacts_verify_path() -> Path:
    return _state_dir() / "mr_db_facts_verify.json"


# ── 94차 #20171 3항: research 캐시 **갱신 실패**를 상태·게시물에 남긴다 ────────────
#  증상: `check.sh ⓪` 이 `timeout 18` 으로 갱신을 돌리므로, 시간이 넘으면 프로세스가 SIGTERM 되어
#  자기 실패를 쓰지 못한다. 그런 회차는 게시물에 '캐시 나이'만 보이고 **왜/ 언제부터 실패했는지**가 없다.
#  수리: 시작할 때 `attempt`(pid·시각)를 먼저 쓰고, 끝나면 `ok` 를 덮는다. 둘의 순서를 박으로
#  "마지막 시도가 안 끝남(timeout/강제종료)"을 확정해 `last_error`·`last_failed_at`·`stale_age_sec` 로
#  상태 파일과 게시 JSON(monitor/latest.json → research_cache_health)에 남긴다.
REFRESH_ATTEMPT_STALE_S = float(os.environ.get("MR_REFRESH_ATTEMPT_STALE_S", "30"))


def _refresh_state_path() -> Path:
    return _state_dir() / "mr_refresh_state.json"


def _read_refresh_state() -> dict:
    try:
        d = json.loads(_refresh_state_path().read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _write_refresh_state(d: dict) -> None:
    p = _refresh_state_path()
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, p)
    except Exception:
        pass


def mark_refresh_attempt(kind: str = "refresh") -> None:
    d = _read_refresh_state()
    d.update(attempt_started_at=iso(), attempt_started_epoch=time.time(),
             attempt_pid=os.getpid(), attempt_kind=kind)
    d.pop("attempt_finished_at", None)
    d.pop("attempt_finished_epoch", None)
    _write_refresh_state(d)


def mark_refresh_ok(doc: dict | None = None, kind: str = "refresh") -> None:
    d = _read_refresh_state()
    now_e = time.time()
    d.update(last_ok_at=iso(), last_ok_epoch=now_e, attempt_finished_at=iso(),
             attempt_finished_epoch=now_e, attempt_kind=kind,
             last_ok_generated_at=(doc or {}).get("generated_at"),
             last_ok_schema=(doc or {}).get("schema"),
             consecutive_failures=0, last_error=None, last_error_at=None)
    _write_refresh_state(d)


def mark_refresh_fail(exc, kind: str = "refresh") -> None:
    d = _read_refresh_state()
    now_e = time.time()
    d.update(last_failed_at=iso(), last_failed_epoch=now_e, attempt_finished_at=iso(),
             attempt_finished_epoch=now_e, attempt_kind=kind,
             last_error="%s: %s" % (type(exc).__name__, str(exc)[:200]),
             last_error_at=iso(),
             consecutive_failures=int(d.get("consecutive_failures") or 0) + 1)
    _write_refresh_state(d)


def cache_health() -> dict:
    """캐시 신선도 + **마지막 갱신이 왜/언제 실패했는지**를 한 블록으로 만든다(게시용).

    반환 필드: cache_age_sec(현재 캐시 나이) · last_ok_at · stale_age_sec(직전 정상값의 나이 — 실패 시)
    · last_error · last_failed_at · attempt_unfinished(마지막 시도가 안 끝남=timeout/강제종료)
    · consecutive_failures · ttl_sec · stale
    """
    st = _read_refresh_state()
    age = cache_age_s()
    if age is not None and age < 0:
        age = 0.0                                  # mtime 해상도 때문에 생기는 음수는 0으로 본다
    try:
        cache_mtime = cache_path().stat().st_mtime
    except OSError:
        try:
            cache_mtime = (RES / "monitor_research_20261120.json").stat().st_mtime
        except OSError:
            cache_mtime = None
    att_e = st.get("attempt_started_epoch")
    fin_e = st.get("attempt_finished_epoch")
    last_ok_e = cache_mtime or st.get("last_ok_epoch")      # 캐시 파일 mtime = 마지막 **성공** 쓰기
    unfinished = bool(att_e and (not fin_e or float(fin_e) < float(att_e))) and \
        (time.time() - float(att_e) > REFRESH_ATTEMPT_STALE_S)
    last_error = st.get("last_error")
    last_failed_at = st.get("last_failed_at")
    if unfinished:
        last_error = last_error or "timeout_or_killed: 마지막 갱신 시도가 끝기록 없이 멈췄다(예: timeout 18초)"
        last_failed_at = last_failed_at or st.get("attempt_started_at")
    ttl = float(os.environ.get("MR_RESEARCH_TTL_S") or 1200)
    return dict(cache_age_sec=age, cache_stale=(None if age is None else age > ttl), ttl_sec=ttl,
                last_ok_at=(iso(_dt(last_ok_e)) if last_ok_e else st.get("last_ok_at")),
                last_ok_generated_at=st.get("last_ok_generated_at"),
                stale_age_sec=(age if (last_error or unfinished) else 0 if age is not None else None),
                last_error=last_error, last_failed_at=last_failed_at,
                attempt_unfinished=unfinished, attempt_started_at=st.get("attempt_started_at"),
                consecutive_failures=int(st.get("consecutive_failures") or 0),
                last_ok_age_sec=(round(time.time() - float(last_ok_e), 1) if last_ok_e else None),
                note=("stale_age_sec = 직전 정상 캐시의 나이(초). last_error/last_failed_at = 마지막 갱신 실패 사유·시각. "
                      "attempt_unfinished=true 면 시도가 끝기록 없이 멈춤(timeout/강제종료)이다 — 이때도 게시물은 "
                      "직전 정상 캐시를 쓰지만, 나이와 사유를 함께 싣는다. "
                      "cache_stale=true 는 값이 아니라 **캐시가 낡았다**는 뜻이다"))


def _read_dbfacts_verify() -> dict:
    try:
        d = json.loads(_dbfacts_verify_path().read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _write_dbfacts_verify(d: dict) -> None:
    p = _dbfacts_verify_path()
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, p)
    except Exception:
        pass


CANDLE_WINDOW_TTL_S = float(os.environ.get("MR_CANDLE_WINDOW_TTL_S", "900"))
CANDLE_WINDOW_BUDGET_S = float(os.environ.get("MR_CANDLE_WINDOW_BUDGET_S", "3.0"))


def _candle_window_path() -> Path:
    return _state_dir() / "mr_candle_window.json"


def _read_candle_window() -> dict:
    try:
        d = json.loads(_candle_window_path().read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _write_candle_window(d: dict) -> None:
    p = _candle_window_path()
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, p)
    except Exception:
        pass


def _candle_window(conn, mkt):
    """(first, last, meta) — MIN/MAX(ts_utc) 를 **TTL 캐시 + 예산** 으로 읽는다.

    왜: 이 조회는 인덱스에 ts_utc 단독 인덱스가 없어 전 구간 스캔이다. 페이지 캐시가 움겼을 때
    실측 KR 19~26초·US 6~25초·UP 0.2초로 들쭉날쭉했고, 18초 갱신 예산을 넘겼다.
    TTL(기본 900초) 안이면 재지 않고, 재더라도 예산(기본 3초)에서 끊고 직전 측정값을
    **나이와 함께** 쓴다(사후에 낡은 값인지 바로 보이게).
    """
    st = _read_candle_window()
    rec = st.get(mkt) or {}
    age = ((time.time() - float(rec["measured_epoch"])) if rec.get("measured_epoch") else None)
    if rec.get("last") is not None and age is not None and age < CANDLE_WINDOW_TTL_S:
        return rec.get("first"), rec.get("last"), {
            "candle_window_method": "cached",
            "candle_window_measured_at": rec.get("measured_at"),
            "candle_window_age_sec": round(age, 1)}
    deadline = time.monotonic() + max(0.5, CANDLE_WINDOW_BUDGET_S)

    def _ph():
        return 1 if time.monotonic() > deadline else 0

    t0 = time.monotonic()
    try:
        conn.set_progress_handler(_ph, 20000)
        # 2026-12-05: MIN/MAX 를 **한 질의로 묶으면** SQLite 가 단일 집계로 계획해
        #   `SCAN candles_1m USING COVERING INDEX`(전 구간) 로 떨어진다 — 인덱스가 있어도
        #   실측 US 12.57초(구 19.48초)·KR 4.53초. 둘을 나누면 각각 인덱스 양 끝 seek 이라
        #   US 0.003/0.004초·KR 0.008/0.006초(3,000배 이상). 같은 값, 같은 읽기 전용 상한.
        # A248(2026-12-08): ts 단독 인덱스를 지운 시장(KR)은 MIN/MAX 가 전 구간 스캔(콜드 10초)이라
        #   예산을 넘긴다. 수집기가 커밋마다 유지하는 `db_meta`(min_ts_utc·max_ts_utc)를 먼저 읽고,
        #   표가 없는 DB(UP= TEXT 시각)는 종전 인덱스 seek 로 돌아간다.
        _meta = {}
        try:
            for _k, _v in conn.execute(
                    "SELECT key, value FROM db_meta WHERE key IN ('min_ts_utc','max_ts_utc')"):
                try:
                    _meta[_k] = int(_v)
                except (TypeError, ValueError):
                    pass
        except sqlite3.Error:
            _meta = {}
        mn = _meta.get("min_ts_utc")
        mx = _meta.get("max_ts_utc")
        if mn is None:
            mn = conn.execute("SELECT MIN(ts_utc) FROM candles_1m").fetchone()[0]
        if mx is None:
            mx = conn.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
    except sqlite3.OperationalError as exc:
        mess = str(exc)
        base = {"candle_window_method": ("stale_cache" if rec.get("last") is not None else "unmeasured"),
                "candle_window_age_sec": (round(age, 1) if age is not None else None),
                "candle_window_measured_at": rec.get("measured_at"),
                "candle_window_budget_s": CANDLE_WINDOW_BUDGET_S,
                "candle_window_seconds": round(time.monotonic() - t0, 2),
                "candle_window_error": ("interrupted" if "interrupt" in mess else mess[:120]),
                "candle_window_note": ("MIN/MAX(ts_utc) 전 구간 스캔이 예산을 넘었다 — 직전 측정값을 "
                                       "나이와 함께 싣는다(신선도 주장에 쓰지 않는다)")}
        if rec.get("last") is not None:
            base["candle_window_stale"] = True
        return rec.get("first"), rec.get("last"), base
    finally:
        try:
            conn.set_progress_handler(None, 0)
        except Exception:
            pass
    st[mkt] = {"first": mn, "last": mx, "measured_at": iso(), "measured_epoch": time.time(),
               "seconds": round(time.monotonic() - t0, 2), "db": DBS[mkt].name}
    _write_candle_window(st)
    return mn, mx, {"candle_window_method": "measured",
                    "candle_window_measured_at": st[mkt]["measured_at"],
                    "candle_window_age_sec": 0.0,
                    "candle_window_seconds": st[mkt]["seconds"]}


def _db_identity(p: Path) -> dict:
    """DB 파일 동일성 판별값 — 크기·mtime·inode·device.

    94차 #20171 3항: `MAX(rowid)` 는 **행이 지워지지 않았을 때만** COUNT(*) 와 같다. DB 파일이
    교체·압축(VACUUM)·아카이브 분할되면 rowid 가 다시 매겨지거나 비게 되므로, 직전 `--verify-counts`
    값은 더 이상 이 파일의 값이 아니다. 그것을 알아채려면 파일 신원을 함께 남겨야 한다.
    """
    try:
        s = Path(p).stat()
        return {"size": s.st_size, "size_mb": round(s.st_size / 1048576.0, 1),
                "mtime": int(s.st_mtime), "inode": int(getattr(s, "st_ino", 0)),
                "device": int(getattr(s, "st_dev", 0))}
    except OSError as exc:
        return {"error": type(exc).__name__}


def _identity_change(prev: dict, cur: dict) -> dict | None:
    """직전 검증 시점과 지금 파일이 **같은 파일/같은 데이터**인지 판별한다.

    반환: None(같음) 또는 dict(reason, detail). reason ∈
      db_replaced(inode/device 바뀜) · size_decreased(삭제·VACUUM·분할) · file_rewritten(mtime 역행)
    """
    if not isinstance(prev, dict) or not prev:
        return None
    if prev.get("error") or cur.get("error"):
        return dict(reason="identity_unreadable", detail={"prev": prev, "cur": cur})
    if prev.get("inode") and cur.get("inode") and (prev["inode"] != cur["inode"]
                                                   or prev.get("device") != cur.get("device")):
        return dict(reason="db_replaced",
                    detail={"inode_before": prev.get("inode"), "inode_now": cur.get("inode")})
    if prev.get("size") is not None and cur.get("size") is not None and cur["size"] < prev["size"]:
        return dict(reason="size_decreased",
                    detail={"size_before": prev.get("size"), "size_now": cur.get("size"),
                            "delta_mb": round((cur["size"] - prev["size"]) / 1048576.0, 1),
                            "note": "행 삭제·VACUUM·아카이브 분할 — 이전 COUNT(*) 는 다른 파일의 값이다"})
    if prev.get("mtime") and cur.get("mtime") and cur["mtime"] < prev["mtime"]:
        return dict(reason="file_rewritten", detail={"mtime_before": prev.get("mtime"),
                                                     "mtime_now": cur.get("mtime")})
    return None


def _invalidate_dbfacts(mkt: str, reason: str, detail: dict | None = None) -> dict:
    """기존 검증값을 **자동 무효화**하고 사유를 남긴다(값은 지우지 않고 audit 에 보존).

    무효화된 뒤에는 `_rowid_count` 가 그 값을 쓰지 않는다(정확값 대신 rowid_max 참고값).
    """
    st = _read_dbfacts_verify()
    rec = st.get(mkt) or {}
    if rec.get("invalidated_epoch"):          # 이미 무효화됨 — 사유만 갱신
        rec["invalidate_reason"] = rec.get("invalidate_reason") or reason
        st[mkt] = rec
        _write_dbfacts_verify(st)
        return rec
    keep = {k: rec.get(k) for k in ("checked_at", "rowid", "count_exact", "equal", "delta",
                                    "verified_epoch", "db_identity")}
    rec.update(invalidated_at=iso(), invalidated_epoch=time.time(), invalidate_reason=reason,
               invalidate_detail=detail or {},
               invalidated_snapshot=keep,
               note="이전 검증값은 무효다 — DB 교체·삭제·압축이 감지됐다. 다음 `--verify-counts`(04시)까지 봉 수는 참고값(MAX(rowid))이다")
    st[mkt] = rec
    _write_dbfacts_verify(st)
    return rec


# ── 95차 #20250 4항: 중간 행 삭제 감시(O(1) 지표 + 고정 표본 지문) ────────────────
SAMPLE_KEYS_N = int(os.environ.get("MR_SAMPLE_KEYS_N") or 160)
SAMPLE_BUDGET_S = float(os.environ.get("MR_SAMPLE_BUDGET_S") or 1.5)


def _sample_key_col(conn):
    """표본 키 열 — symbol 우선, 없으면 market(테스트·구형 DB)."""
    try:
        cols = [r[1] for r in conn.execute("PRAGMA table_info(candles_1m)")]
    except sqlite3.Error:
        return None
    for c in ("symbol", "market"):
        if c in cols:
            return c
    return None


def _tripwire_metrics(conn, p):
    """파일·페이지 수준 O(1) 지표. 중간 삭제로 페이지가 비면 freelist 가 늘어난다."""
    out = {}
    for name, q in (("page_count", "PRAGMA page_count"),
                    ("freelist_count", "PRAGMA freelist_count"),
                    ("page_size", "PRAGMA page_size")):
        try:
            out[name] = int(conn.execute(q).fetchone()[0])
        except (sqlite3.Error, TypeError) as exc:
            out[name + "_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:60])
    try:
        with open(p, "rb") as f:
            h = f.read(100)
        if len(h) >= 100:
            out["file_change_counter"] = int.from_bytes(h[24:28], "big")
            out["schema_cookie"] = int.from_bytes(h[40:44], "big")
    except OSError as exc:
        out["header_error"] = type(exc).__name__
    return out


def _sample_spec(conn, n=SAMPLE_KEYS_N):
    """검증 시점 표본: 종목을 정렬해 고르게 n개 뽑고 종목별 (행수, ts합, 최대 ts) 를 저장."""
    col = _sample_key_col(conn)
    if not col:
        return {}, None
    try:
        keys = [r[0] for r in conn.execute(
            "SELECT DISTINCT %s FROM candles_1m ORDER BY %s" % (col, col))]
    except sqlite3.Error:
        return {}, col
    if not keys:
        return {}, col
    step = max(1, len(keys) // n)
    # 95차: 04시 검증마다 표본 구간을 **돌린다**(연중일 % step) — 며칠에 걸쳐 전 종목이 표본에 들어온다.
    off = (datetime.now(KST).timetuple().tm_yday if "KST" in globals()
           else int(time.strftime("%j"))) % step
    picked = keys[off::step][:n]
    spec = {}
    for k in picked:
        try:
            cnt, sm, mx = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(ts_utc),0), MAX(ts_utc) FROM candles_1m WHERE %s=?"
                % col, (k,)).fetchone()
        except sqlite3.Error:
            continue
        spec[str(k)] = {"n": int(cnt), "sum": int(sm or 0), "max": mx}
    return spec, col


def _sample_compare(conn, col, spec, budget_s=SAMPLE_BUDGET_S):
    """표본 종목을 **검증 시점 상한(ts<=max)** 으로 다시 잰다 — 신규 봉은 영향이 없다."""
    if not spec or not col:
        return None, {"checked": 0, "skipped": "no_sample"}
    t0 = time.monotonic()
    checked, mismatch, partial = 0, [], False
    for k, v in spec.items():
        if v.get("max") is None:
            continue
        if time.monotonic() - t0 > budget_s:
            partial = True
            break
        try:
            cnt, sm, mx = conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(ts_utc),0), MAX(ts_utc) FROM candles_1m "
                "WHERE %s=? AND ts_utc<=?" % col, (k, v.get("max"))).fetchone()
        except sqlite3.Error as exc:
            return None, {"checked": checked, "error": "%s: %s" % (type(exc).__name__, str(exc)[:80])}
        checked += 1
        if int(cnt) != int(v["n"]) or int(sm or 0) != int(v["sum"]):
            mismatch.append({"key": k, "n_before": int(v["n"]), "n_now": int(cnt),
                             "sum_before": int(v["sum"]), "sum_now": int(sm or 0)})
    detail = {"checked": checked, "of": len(spec), "partial": partial,
              "seconds": round(time.monotonic() - t0, 3)}
    if mismatch:
        detail["mismatch"] = mismatch[:5]
        detail["mismatch_n"] = len(mismatch)
        return "sample_mismatch", detail
    return None, detail


def _middle_delete_scan(conn, mkt, ver):
    """중간 행 삭제 감시 — (reason, detail) 또는 (None, 관측 요약).

    reason ∈ freelist_increased · page_count_decreased · sample_mismatch
    """
    p = DBS[mkt]
    now = _tripwire_metrics(conn, p)
    prev = (ver.get("tripwires") or {})
    obs = {"page_count": now.get("page_count"), "freelist_count": now.get("freelist_count"),
           "page_count_before": prev.get("page_count"),
           "freelist_before": prev.get("freelist_count")}
    if prev.get("freelist_count") is not None and now.get("freelist_count") is not None \
            and now["freelist_count"] > prev["freelist_count"]:
        return "freelist_increased", dict(obs, note="페이지가 비었다 — 묶음 중간 삭제·VACUUM 흔적",
                                          pages_freed=now["freelist_count"] - prev["freelist_count"])
    if prev.get("page_count") is not None and now.get("page_count") is not None \
            and now["page_count"] < prev["page_count"]:
        return "page_count_decreased", dict(obs, note="파일 페이지 수가 줄었다")
    col = ver.get("sample_col") or _sample_key_col(conn)
    reason, det = _sample_compare(conn, col, ver.get("sample") or {})
    obs["sample"] = det
    if reason:
        return reason, dict(obs, note="표본 종목의 (행수·ts합)이 검증 시점과 다르다 — 중간 행 삭제")
    return None, obs


def _verified_is_source_backed(ver: dict):
    """검증값이 **라이브 원본 DB 의 사실인지** 판정한다 → (bool, 사유|None).

    97차 0031 후속(2026-11-28) — 실제 사고: 04:00 `--verify-counts` 가 `safe_ro` 의 ⓪ 경로로
    **분할 전 옛 복제본**(`upbit_1m.replica.db`, 2,544,674행)을 읽고도 신원(`db_identity`)은
    **원본 경로** 것을 적어, 라이브 977,245행이 2,531,661행인 것처럼 남았다. 신원이 원본과 같으니
    `_identity_change` 도 걸리지 않았다. 그래서 이제는 레코드가 **실제로 읽은 파일**을
    (`verified_target`·`read_file`·`db_identity`) 남기고, 여기서 그것을 본다:
      · `verified_for_source=true` → 쓴다(원본 직접 · 원본의 일관 스냅숏 · 신선도 증명된 복제본)
      · 레코드에 표시가 없으면(구 레코드) `read_mode` 가 replica 로 시작하면 **쓰지 않는다**
      · `verified_target="replica"` 인데 증명이 없으면 쓰지 않는다
    """
    if not ver:
        return True, None
    if "verified_for_source" in ver:
        return (True, None) if ver.get("verified_for_source") is True else \
            (False, "verified_from_replica_no_proof")
    tgt = ver.get("verified_target")
    if tgt == "source":
        return True, None
    mode = str(ver.get("read_mode") or "")
    if tgt == "replica" or mode.startswith("replica"):
        return False, "verified_from_replica_no_proof"
    return True, None


def _rowid_count(conn, mkt):
    """(n, meta) — O(1) MAX(rowid) 를 **빠른 참고값**으로 쓴다. 검증된 정확값은 조건이 맞을 때만.

    94차 #20171 3항:
      · `MAX(rowid)` 는 참고값이다(`candle_count_method=rowid_max`).
      · 정확한 `COUNT(*)` 는 `--verify-counts`(5분 경로 밖)로만 재고, `candle_count_verified_at` 을 붙인다.
      · DB 교체(inode/device)·크기 감소(삭제·VACUUM·분할)·rowid 감소가 보이면 검증값을 **자동 무효화**한다.
    97차 0031 후속: 검증값이 **복제본에서 잰 값**이면 라이브 사실로 쓰지 않고 무효화한다(위 함수).
    """
    rowid = int(conn.execute("SELECT COALESCE(MAX(rowid),0) FROM candles_1m").fetchone()[0])
    ver = (_read_dbfacts_verify().get(mkt) or {})
    ident_now = _db_identity(DBS[mkt])
    equal_at = ver.get("checked_at") or ver.get("verified_at")
    backed, not_backed_reason = _verified_is_source_backed(ver)
    meta = {
        "candle_count_method": "rowid_max",
        "candle_count_label": "빠른 참고값(MAX(rowid)) — COUNT(*) 와 다를 수 있다",
        "candle_count_query": "SELECT MAX(rowid) FROM candles_1m",
        "candle_count_verified_at": equal_at,
        "candle_count_verified_age_sec": (round(time.time() - float(ver["verified_epoch"]), 1)
                                          if ver.get("verified_epoch") else None),
        "candle_count_verified_invalidated": bool(ver.get("invalidated_epoch")),
        "candle_count_verified_invalidate_reason": ver.get("invalidate_reason"),
        "candle_count_verified_invalidated_at": ver.get("invalidated_at"),
        "candle_count_equals_count_star": ver.get("equal"),
        # 97차 0031 후속: 검증값이 **어느 파일**을 잰 것인지 게시물에 함께 싣는다
        #  (원본 직접 / 원본의 일관 스냅숏 / 복제본). 복제본은 증명이 없으면 쓰지 않는다.
        "candle_count_verified_target": ver.get("verified_target"),
        "candle_count_verified_for_source": (None if not ver else backed),
        "candle_count_verified_read_file": ver.get("read_file"),
        "candle_count_verified_identity_matches_source": ver.get("identity_matches_source"),
        "candle_count_note": ("MAX(rowid) — 행 삭제·압축(VACUUM)·DB 교체가 없으면 COUNT(*)와 같다. "
                              "`--verify-counts` 일치 확인 시각·당시 rowid 를 함께 싣는다"),
        "rowid_max": rowid,
        "db_identity_now": ident_now,
    }
    # ── 자동 무효화: ① 이미 무효 ② 파일 교체/크기 감소 ③ rowid 감소 ④ 복제본에서 잰 값(원본 사실 아님)
    change = None
    if ver.get("invalidated_epoch"):
        change = dict(reason=ver.get("invalidate_reason") or "invalidated", detail=ver.get("invalidate_detail"))
    elif ver and not backed:
        change = dict(reason=not_backed_reason or "verified_not_source",
                      detail={"verified_target": ver.get("verified_target"),
                              "read_mode": ver.get("read_mode"),
                              "read_file": ver.get("read_file"),
                              "rowid_measured": ver.get("rowid"),
                              "count_exact_measured": ver.get("count_exact"),
                              "rowid_now": rowid,
                              "note": ("복제본(또는 신선도 미증명 사본)에서 잰 값이다 — 라이브 원본의 사실로 쓰지 않는다. "
                                       "복제본은 분할·아카이브 뒤에도 증분 INSERT 만 하면 옛 행을 그대로 갖는다")})
    elif ver:
        change = _identity_change(ver.get("source_identity") or ver.get("db_identity") or {}, ident_now)
        if change is None and ver.get("rowid") is not None and rowid < int(ver["rowid"]):
            change = dict(reason="rowid_decreased",
                          detail={"rowid_before": int(ver["rowid"]), "rowid_now": rowid,
                                  "note": "행 삭제·VACUUM·재적재 — rowid 가 다시 매겨졌다"})

    col = ver.get("sample_col") or _sample_key_col(conn)
    check = None
    if ver.get("tripwires") or ver.get("sample"):
        try:
            mreason, mdetail = _middle_delete_scan(conn, mkt, ver)
            meta["candle_count_middle_delete_guard"] = dict(
                method="tripwire(freelist/page_count)+sample_fingerprint",
                sample_keys=len(ver.get("sample") or {}), sample_col=col,
                detail=mdetail, detected=mreason)
            if mreason and not ver.get("invalidated_epoch"):
                check = dict(reason=mreason, detail=mdetail)
        except sqlite3.Error as exc:
            meta["candle_count_middle_delete_guard"] = {
                "method": "tripwire+sample", "error": "%s: %s" % (type(exc).__name__, str(exc)[:100])}
    if change is None:
        change = check
    if change and not ver.get("invalidated_epoch"):
        ver = _invalidate_dbfacts(mkt, change.get("reason") or "unknown", change.get("detail"))
        meta.update(candle_count_verified_invalidated=True,
                    candle_count_verified_invalidate_reason=ver.get("invalidate_reason"),
                    candle_count_verified_invalidated_at=ver.get("invalidated_at"),
                    candle_count_note=("검증값을 무효화했다(%s) — 봉 수는 참고값(MAX(rowid))이다. "
                                       "정확값은 `--verify-counts`(04시)에서 다시 잰다" % ver.get("invalidate_reason")))
    if (backed and not ver.get("invalidated_epoch") and ver.get("rowid") is not None
            and int(ver["rowid"]) == rowid and ver.get("count_exact") is not None):
        meta.update(candle_count_method="count_exact",
                    candle_count_label="정확값(COUNT(*) · 검증 시점 %s)" % (equal_at or "미기록"),
                    candle_count_query="SELECT COUNT(*) FROM candles_1m",
                    candle_count_source="verified_snapshot",
                    candle_count_verified_at=equal_at)
        return int(ver["count_exact"]), meta
    if ver.get("equal") is False and not ver.get("invalidated_epoch"):
        meta["candle_count_note"] = ("MAX(rowid) ≠ COUNT(*) 로 확인된 이력이 있다 — 봉 수를 확정하지 않는다")
        return None, meta
    return rowid, meta


def _read_target_of(info: dict) -> str:
    """`safe_ro.open_ro` 가 실제로 연 대상 → "source"·"snapshot"·"replica"."""
    mode = str((info or {}).get("mode") or "")
    if mode == "ro":
        return "source"
    if mode.startswith("replica"):
        return "replica"
    if mode.startswith("snapshot"):
        return "snapshot"
    return mode or "unknown"


def _replica_read_proof(p: Path, rep_path: Path) -> dict:
    """복제본으로 잰 COUNT(*) 를 **라이브 사실로 써도 되는지** 증명한다(모두 통과해야 신뢰).

    원본을 직접 못 열어 복제본으로 폴백했을 때의 안전장치다. 실증된 사고(2026-11-28 04:00):
    분할 전에 만든 복제본이 증분 INSERT 만 되면서 원본에 없는 옛 행을 1,567,000행이나 갖고 있었고,
    크기(379.8MB)가 원본(197.6MB)보다 훨씬 컸는데도 manifest 는 status=ok 라서 그대로 읽혔다.
      ① 크기: 복제본이 원본 + 여유(WAL·freelist)보다 크면 원본에 없는 행이 있다 → 불신
      ② manifest.status == ok (수집기가 게시를 마쳤다는 증거)
    행 수가 같으나 내용만 다른 복제본은 이 싸은 증명으로는 못 잡는다 — 그쪽은 04:00 전종목
    표본(`_sample_spec`)과 `_rowid_count` 의 신원·rowid 무효화가 맡는다.
    """
    ev = {"source": None, "replica": None, "problems": [],
          "tolerance_bytes": None, "manifest_status": None, "manifest_at": None}
    try:
        src = _db_identity(p)
        rep = _db_identity(rep_path)
    except OSError as exc:
        return dict(ev, problems=["stat_error:%s" % type(exc).__name__], trusted=False)
    ev.update(source=src, replica=rep)
    try:
        import wal_replica as _WT
        tol = _WT.size_tolerance(src.get("size"), p)
    except Exception:                            # noqa: BLE001
        tol = int((src.get("size") or 0) * 0.05)
    ev["tolerance_bytes"] = tol
    if src.get("size") and rep.get("size") and rep["size"] > src["size"] + tol:
        ev["problems"].append("replica_larger_than_source(size=%d>%d+tol)" % (rep["size"], src["size"]))
    try:
        import wal_replica as _WR
        man = _WR.read_manifest(p) or {}
        ev["manifest_status"] = man.get("status")
        ev["manifest_at"] = man.get("generated_at")
        if man.get("status") != "ok":
            ev["problems"].append("manifest_status_%s" % man.get("status"))
    except Exception as exc:                     # noqa: BLE001 — 증명 실패는 신뢰 실패로 본다
        ev["problems"].append("manifest_unreadable:%s" % type(exc).__name__)
    st = _collector_stats("upbit") if p.name.startswith("upbit") else None
    ev["collector_stats_at"] = (st or {}).get("generated_at")
    ev["trusted"] = not ev["problems"]
    return ev


def verify_counts(verbose=True, invoked_by=None, prefer_source=True) -> dict:
    """오프라인 일회 확인 — 세 시장 COUNT(*) 와 MAX(rowid) 를 실제로 재고 state 에 남긴다.

    **5분 게시 경로 밖에서만** 돌린다(`check.sh ⓪` 은 `--refresh` 만 쓰고 이 함수를 부르지 않는다;
    호출 지점은 04시 액션의 `--verify-counts` 뿐이다).

    97차 0031 후속(2026-11-28) — 이 함수는 **"라이브 DB 의 행 수"를 재는 일**이다. 그래서
      · 원본을 먼저 연다(`prefer_source=True` → `safe_ro(prefer_replica=False)`). 복제본은 읽기 편의용
        사본일 뿐이고, 분할·아카이브 뒤에는 옛 행을 그대로 갖고 있을 수 있다.
      · 레코드에는 **실제로 읽은 파일**의 모습을 남긴다: `verified_target`(source/snapshot/replica)·
        `read_file`·`db_identity`(읽은 파일 신원)·`source_identity`(원본 경로 신원)·`identity_matches_source`.
      · 부득이 복제본으로 폴백했으면 `_replica_read_proof` 로 신선도를 증명하고, 증명이 안 되면
        `count_exact`·`equal` 을 **None 으로 두고** 잰 값을 `replica_observed` 에만 보존한다(게시 금지).
    """
    st = _read_dbfacts_verify()
    out = {}
    why = invoked_by or os.environ.get("MR_VERIFY_INVOKED_BY") or "cli:--verify-counts"
    for mkt, p in DBS.items():
        ident_src = _db_identity(p)
        rec = {"db": p.name, "checked_at": iso(), "verified_epoch": time.time(),
               "source_identity": ident_src,
               "invoked_by": why, "publish_path": False,
               "publish_path_note": "5분 갱신 경로(--refresh)는 이 확인을 부르지 않는다",
               "prefer_source": bool(prefer_source)}
        try:
            # 2026-12-03 DOT01: 스냅숏·health 는 **쓸 수 있는 곳**(예약 샌드박스에서는 자기 state/)에만 만든다.
            #   종전 `WS/tmp` 는 샌드박스에서 쓰기 불가라 ③ 스냅숏 폴백이 통째로 죽어 있었다.
            conn, info = safe_ro.open_ro(p, snap_dir=_state_dir() / "db_snapshots",
                                         health_path=_state_dir() / "db_read_health.json", label=mkt,
                                         prefer_replica=(not prefer_source), retries=6, timeout=10.0)
            try:
                read_path = Path((info or {}).get("snapshot") or p)
                target = _read_target_of(info)
                # 97차 0031 후속: MAX(rowid) 와 COUNT(*) 를 **한 읽기 트랜잭션**에서 잰다.
                #  수집기가 1분봉을 계속 붙이는 중이면 두 질의 사이에 행이 들어와 equal=false
                #  (행 삭제로 오진) 가 되었다. WAL 읽기 트랜잭션은 한 시점의 스냅숏을 본다.
                tx = False
                try:
                    conn.execute("BEGIN")
                    tx = True
                except sqlite3.Error:
                    tx = False
                t0 = time.monotonic()
                n_rowid = int(conn.execute("SELECT COALESCE(MAX(rowid),0) FROM candles_1m").fetchone()[0])
                rec["rowid"] = n_rowid
                rec["rowid_sec"] = round(time.monotonic() - t0, 2)
                t0 = time.monotonic()
                n_exact = int(conn.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0])
                rec.update(count_exact=n_exact, count_sec=round(time.monotonic() - t0, 2),
                           equal=(n_exact == n_rowid), delta=n_exact - n_rowid,
                           read_mode=info.get("mode"), snapshot_read_tx=tx)
                try:
                    rec["tripwires"] = _tripwire_metrics(conn, read_path)
                    rec["sample"], rec["sample_col"] = _sample_spec(conn)
                    rec["sample_n"] = len(rec["sample"])
                except sqlite3.Error as exc:
                    rec["tripwire_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:100])
                finally:
                    if tx:
                        try:
                            conn.execute("ROLLBACK")
                        except sqlite3.Error:
                            pass
            finally:
                conn.close()
            # ── 실제로 읽은 파일의 신원을 기록한다(원본 경로 것을 대신 적지 않는다).
            ident_read = _db_identity(read_path)
            rec.update(verified_target=target, read_file=read_path.name,
                       db_identity=ident_read,
                       identity_matches_source=bool(
                           ident_read.get("inode") and ident_src.get("inode")
                           and ident_read.get("inode") == ident_src.get("inode")
                           and ident_read.get("device") == ident_src.get("device")),
                       read_identity={"size": ident_read.get("size"),
                                      "size_mb": ident_read.get("size_mb"),
                                      "inode": ident_read.get("inode")})
            if target == "source":
                rec["verified_for_source"] = True
                rec["verified_note"] = "원본 DB 를 직접 열어 잰 값(mode=ro)"
            elif target == "snapshot":
                rec["verified_for_source"] = True
                rec["verified_note"] = ("원본의 일관 온라인 백업 스냅숏을 잰 값 — 행 번호는 원본과 같다"
                                        "(스냅숏 시점 기준)")
            else:
                proof = _replica_read_proof(p, read_path) if target == "replica" else {}
                rec["replica_proof"] = proof
                trusted = bool(proof.get("trusted"))
                rec["verified_for_source"] = trusted
                if trusted:
                    rec["verified_note"] = ("복제본에서 잰 값 — 신선도 증명 통과(크기 %sMB ≤ 원본 %sMB + 여유, manifest %s)"
                                             % ((proof.get("replica") or {}).get("size_mb"),
                                                (proof.get("source") or {}).get("size_mb"),
                                                proof.get("manifest_status")))
                else:
                    rec["verified_note"] = ("복제본에서 잰 값이지만 신선도 증명 실패(%s) — 라이브 사실로 쓰지 않는다"
                                             % "; ".join(proof.get("problems") or ["unknown"]))
                if not trusted:
                    rec["replica_observed"] = {"rowid": rec.get("rowid"),
                                               "count_exact": rec.get("count_exact"),
                                               "equal": rec.get("equal"),
                                               "read_file": rec.get("read_file"),
                                               "note": "증명 실패 복제본 값 — 게시·무효화 판정 근거로 쓰지 않는다"}
                    rec.update(count_exact=None, equal=None, delta=None,
                               refused_reason="replica_not_fresh")
        except Exception as exc:                     # noqa: BLE001 — 확인 실패는 그대로 남긴다
            rec.update(count_exact=None, equal=None, verified_for_source=False,
                       error="%s: %s" % (type(exc).__name__, str(exc)[:160]))
        # 새 확인은 이전 무효화 기록을 대체한다(무효화 사유는 audit 로 보존).
        prev = st.get(mkt) or {}
        if prev.get("invalidated_epoch"):
            rec["previous_invalidated"] = {k: prev.get(k) for k in
                                           ("invalidated_at", "invalidate_reason", "invalidate_detail")}
        st[mkt] = rec
        out[mkt] = rec
        if verbose:
            print("[verify]", mkt, json.dumps({k: rec.get(k) for k in
                                               ("verified_target", "verified_for_source", "read_file",
                                                "rowid", "count_exact", "equal", "count_sec", "read_mode",
                                                "refused_reason")}, ensure_ascii=False))
    _write_dbfacts_verify(st)
    return out



def db_facts(mkt):
    p = DBS[mkt]
    out = {"source_id": p.name, "candle_count": None, "last_candle": None,
           "first_candle": None, "universe": None, "collector_errors": None,
           "query": "SELECT MAX(rowid) FROM candles_1m"}
    if not p.exists():
        out["error"] = "db_missing"
        return out
    st = _collector_stats(mkt)
    if st:
        # 관측된 정의를 그대로 싣는다(SUM(fetch_log.candles_saved) ≠ COUNT(*) — P0-7).
        out.update(candle_count=int(st.get("candles_1m") or 0),
                   universe=int(st.get("symbols") or 0),
                   collector_errors=int(st.get("errors") or 0),
                   last_candle=(st.get("last_candle_kst") or "")[:16] or None,
                   first_candle=(st.get("first_candle_kst") or "")[:16] or None,
                   query="collector dashboard_stats.json (SUM(fetch_log.candles_saved))",
                   candle_count_method="collector_stats_sum_saved",
                   candle_count_query="SUM(fetch_log.candles_saved) — 수집기 stats",
                   candle_count_note=("수집기가 자기 회차에 남긴 SUM(candles_saved). COUNT(*) 고유 행 수가 "
                                      "아니므로 고유 행 수는 별도 실측이 필요하다"),
                   candle_window_method="collector_stats",
                   candle_window_measured_at=st.get("generated_at"),
                   stats_generated_at=st.get("generated_at"))
        # 97차 0031 후속: 수집기 통계(SUM) 를 주로 쓰는 회차에도 **04:00 COUNT(*) 검증값과
        #   그 값을 잰 파일**(source/snapshot/replica)을 함께 싣는다 — 복제본에서 잰 값이 라이브값처럼
        #   보였던 사고를 게시물에서 바로 구분할 수 있게 한다(검증값을 이번 회차 값으로 승격하지는 않는다).
        try:
            ver = _read_dbfacts_verify().get(mkt) or {}
            if ver:
                backed, _why = _verified_is_source_backed(ver)
                out.update(candle_count_verified_at=ver.get("checked_at") or ver.get("verified_at"),
                           candle_count_verified_rows=ver.get("count_exact"),
                           candle_count_equals_count_star=ver.get("equal"),
                           candle_count_verified_target=ver.get("verified_target"),
                           candle_count_verified_for_source=backed,
                           candle_count_verified_read_file=ver.get("read_file"),
                           candle_count_verified_invalidated=bool(ver.get("invalidated_epoch")),
                           candle_count_verified_invalidate_reason=ver.get("invalidate_reason"))
        except Exception:                            # noqa: BLE001 — 상태 파일 오류로 본문을 잃지 않는다
            pass
        try:
            out["db_identity"] = {"size": p.stat().st_size, "mtime": int(p.stat().st_mtime)}
        except OSError:
            pass
        return out
    try:
        conn, _info = safe_ro.open_ro(p, snap_dir=_state_dir() / "db_snapshots",
                                     health_path=_state_dir() / "db_read_health.json", label=mkt)
        try:
            n, cmeta = _rowid_count(conn, mkt)          # 93차: COUNT(*) 전면 스캔 제거(위 주석)
            out["candle_count"] = n
            out.update(cmeta)
            out["query"] = cmeta["candle_count_query"]
            mn, mx, wmeta = _candle_window(conn, mkt)   # 93차: MIN/MAX 전 구간 스캔 예산·TTL 캐시
            out.update(wmeta)
            def _f(v):
                """ts_utc 정규화 — UP 은 ISO 문자열(UTC), KR/US 는 epoch 정수다. 둘 다 KST 오프셋으로 표기."""
                if v is None:
                    return None
                if isinstance(v, str):
                    try:
                        dt = datetime.strptime(v[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                        return dt.astimezone(KST).strftime("%Y-%m-%dT%H:%M+09:00")
                    except ValueError:
                        return v[:16]
                return datetime.fromtimestamp(int(v), KST).strftime("%Y-%m-%dT%H:%M+09:00")
            out["first_candle"], out["last_candle"] = _f(mn), _f(mx)
            out["universe"] = int(conn.execute(
                "SELECT COUNT(*) FROM fetch_log").fetchone()[0])
            out["universe_def"] = "fetch_log rows (감시 종목)"
            try:
                out["collector_errors"] = int(conn.execute(
                    "SELECT COUNT(*) FROM fetch_log WHERE status='error'").fetchone()[0])
            except sqlite3.Error:
                out["collector_errors"] = None
            out["db_identity"] = {"size": p.stat().st_size, "mtime": int(p.stat().st_mtime)}
        finally:
            conn.close()
    except Exception as exc:
        out["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
    return out


def _sig_time(s):
    """신호 시각 문자열(정렬 가능) — daily 는 signal_date, 분봉 트랙은 signal_bar_ts/first_seen_at."""
    for k in ("signal_date", "signal_bar_ts", "first_seen_at", "entry_ts"):
        v = (s or {}).get(k)
        if v:
            return str(v)[:19]
    return None


def _track_ledger(name, p, tries=3):
    """전진 장부 1개 — state 파일을 읽고, 잠짐 안 보이면 `.lastgood` 로 떨어져 내린다.

    2026-11-30 18:13 회차에 공유 state 마운트에서 GEN3 장부가 잠짐 안 보이면서
    이 캐시의 전진 블록에서도 트랙이 빠졌다. 읽기 실패(일시)와 진짜 없음을 구분하고,
    직전 정상본이 있으면 그 값을 `ledger_source` 로 밝혀 쓴다.
    """
    p = Path(p)
    for i in range(max(1, int(tries))):
        d = load(p)
        if isinstance(d, dict) and d.get("track"):
            return {"track": name, "ledger": d, "stats": d.get("stats") or {}}
        if i + 1 < tries:
            time.sleep(0.15)
    lg = load(p.with_name(p.stem + ".lastgood.json"))
    if isinstance(lg, dict) and lg.get("track"):
        return {"track": name, "ledger": lg, "stats": lg.get("stats") or {},
                "ledger_source": "lastgood",
                "note": "state 파일을 읽지 못해 직전 정상본(.lastgood) 값으로 싣는다"}
    return {"track": name, "status": "state_missing"}


def forward_block(mkt):
    """전진검증(실시간 가상 체결) 장부 — Shadow 와 **분리된** 이름·분모로 센다."""
    tracks, rows = [], []
    closed = wins = signals = entries = opened = 0
    sum_pnl = 0.0
    last = None
    err = None
    first_sig = last_sig = None
    buckets = Counter()
    for name, p in FT_STATE.get(mkt, []):
        t = _track_ledger(name, p)
        if t.get("status") == "state_missing":
            tracks.append({"track": name, "status": "state_missing"})
            continue
        d, st = t["ledger"], t["stats"]
        n_c = int(st.get("n_closed") or 0)
        closed += n_c
        wins += int(st.get("wins") or 0)
        n_sig = int(st.get("signals_detected") or 0)
        signals += n_sig
        entries += int(st.get("entries") or 0)
        opened += int(st.get("open_positions") if st.get("open_positions") is not None
                      else len(d.get("open") or []))
        sum_pnl += float(st.get("sum_pnl_pct") or 0.0)
        ls = d.get("last_status") or {}
        err = ls.get("errors") or err
        if d.get("last_run_at") and (last is None or d["last_run_at"] > last):
            last = d["last_run_at"]
        # 신호 시각은 장부마다 다른 키에 남는다(daily: signal_date / intraday: signal_bar_ts·first_seen_at).
        for s in (d.get("signals") or []):
            sd = _sig_time(s)
            if sd:
                first_sig = sd if first_sig is None or sd < first_sig else first_sig
                last_sig = sd if last_sig is None or sd > last_sig else last_sig
        for s in (d.get("open") or []) + (d.get("closed") or []):
            sd = _sig_time(s)
            if sd:
                first_sig = sd if first_sig is None or sd < first_sig else first_sig
                last_sig = sd if last_sig is None or sd > last_sig else last_sig
        for b, n in ((st.get("buckets") or {}).items()):
            buckets[b] += int(n or 0)
        rows.append({"track": name, "closed": n_c, "wins": int(st.get("wins") or 0),
                     "win_rate": st.get("win_rate"), "open": st.get("open_positions"),
                     "signals": st.get("signals_detected"), "last_run_at": d.get("last_run_at"),
                     "ledger_version": d.get("ledger_version"),
                     "ledger_source": t.get("ledger_source") or "state",
                     "note": t.get("note"),
                     "prospective": st.get("prospective")})
        for b, n in (st.get("buckets") or {}).items():
            pass
    return {
        "tracks": rows,
        "signals_observed": signals,
        "closed_total": closed,
        "wins_total": wins,
        "entries_total": entries,
        "open_total": opened,
        "sum_pnl_pct": round(sum_pnl, 3),
        "last_success": last,
        "errors": ([str(e)[:120] for e in err] if isinstance(err, list) else (err or None)),
        "first_signal_date": first_sig,
        "last_signal_date": last_sig,
        "buckets": dict(buckets),
    }


# ── 46차 P0-B: 원장 읽기 경로(query_error 복구) ────────────────────────────
#  증상(실측)
#    · 2026-11-21 발행된 monitor/latest.json 60회 중 23회 이상이 query_error 였고, 그때는 **3시장이 동시에**
#      실패했다(세 시장이 같은 knowledge.db 한 파일을 읽는다). 같은 버그의 발행본을 보면 시장별 1분봉 DB
#      조회는 정상(candle_count·data_cutoff 있음)인데 knowledge.db 계열 필드만 전부 null 이다.
#    · 재현(실원장 사본 + 이 파일의 shadow_block 그대로):
#       ① 쓰기 트랜잭션이 8초 busy_timeout 을 넘기면  'database is locked' (SQLITE_BUSY=5)
#       ② 회전이 깔끔히 끝나 -wal/-shm 이 지워진 뒤 디렉토리가 리더에게 쓰기 불가면
#          'attempt to write a readonly database' (SQLITE_READONLY_DIRECTORY=1544)
#
#  구조
#    ① mode=ro 직결 + **프로브 조회**(connect() 는 파일을 건드리지 않는다 — 첫 조회가 실제 실패 지점)
#    ② 짧은 백오프 재시도 — 합계 대기 상한(LEDGER_MAX_WAIT_S)까지만
#    ③ 일관 사본 스냅숏 — 원장 db/-wal/-shm 을 **자기 state/ 디렉토리**로 복사해 그 사본을 읽는다.
#       SQLite 가 디렉토리 쓰기를 거부해도 파일 복사는 가능하고, -wal 을 함께 복사하면 사본이 스스로 복구한다.
#       검증은 실제 조회로 한다 — 깨진 사본은 실패로 남고 0 으로 보고하지 않는다.
#    ④ 직전 정상 사본(TTL 이내)을 쓴다 — 그럴 때는 data_age_sec 로 얼마나 느린 값인지 반드시 밝힌다.
#  실패 격리 · 캐시 상태 분리
#    · query_attempt_at / query_status / last_good_at / error_code / data_age_sec 를 **따로** 기록한다.
#    · 실패해도 지표를 0 으로 만들지 않는다 — 현재값은 null(미측정), 직전 정상값은 shadow_last_good 에
#      시각·나이와 함께 별도로 둔다.
LEDGER_MAX_WAIT_S = float(os.environ.get("P46_LEDGER_MAX_WAIT_S", "6.0"))
LEDGER_ATTEMPTS = max(1, int(os.environ.get("P46_LEDGER_ATTEMPTS", "4")))
LEDGER_BACKOFF = (0.15, 0.4, 0.9, 1.6)
LEDGER_SNAPSHOT_TTL_S = float(os.environ.get("P46_LEDGER_SNAPSHOT_TTL_S", "1800.0"))
# 사본을 새로 뜨는 비용(185MB 복사)을 회차마다 치르지 않기 위한 재사용 창. 이보다 오래된 사본만 새로 만든다.
LEDGER_SNAPSHOT_REUSE_S = float(os.environ.get("P46_LEDGER_SNAPSHOT_REUSE_S", "300.0"))
LEDGER_OPEN_TIMEOUT_S = float(os.environ.get("P46_LEDGER_OPEN_TIMEOUT_S", "2.5"))
SQLITE_CODE_NAME = {5: "SQLITE_BUSY", 6: "SQLITE_LOCKED", 10: "SQLITE_IOERR", 13: "SQLITE_FULL",
                    14: "SQLITE_CANTOPEN", 8: "SQLITE_READONLY", 1544: "SQLITE_READONLY_DIRECTORY",
                    261: "SQLITE_BUSY_RECOVERY", 517: "SQLITE_BUSY_SNAPSHOT"}
_LEDGER_CACHE = {}


def _dt(epoch):
    return datetime.fromtimestamp(float(epoch), KST)


def _state_dir() -> Path:
    d = os.environ.get("DASH_STATE_DIR")
    return Path(d) if d else RES


def _ledger_state_path() -> Path:
    return _state_dir() / "monitor_ledger_state.json"


def _read_ledger_state() -> dict:
    try:
        d = json.loads(_ledger_state_path().read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def _write_ledger_state(d: dict) -> None:
    p = _ledger_state_path()
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, p)
    except Exception:
        pass


def _err_fields(exc):
    code = getattr(exc, "sqlite_errorcode", None)
    name = getattr(exc, "sqlite_errorname", None) or SQLITE_CODE_NAME.get(code)
    return dict(error_code=code, error_name=name,
                error_text="%s: %s" % (type(exc).__name__, str(exc)[:300]))


def _open_ro_probe(path, timeout=None):
    """mode=ro 로 열고 **실제로 읽히는지** 확인한다(connect() 는 파일을 건드리지 않는다)."""
    to = timeout or LEDGER_OPEN_TIMEOUT_S
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=to)
    try:
        c.execute("PRAGMA busy_timeout=%d" % int(to * 1000))
        c.execute("PRAGMA temp_store=MEMORY")
        c.execute("PRAGMA query_only=1")
        c.execute("SELECT count(*) FROM sqlite_master").fetchone()
        c.execute("SELECT count(*) FROM prod_signals WHERE market='UP'").fetchone()
        return c
    except Exception:
        try:
            c.close()
        except Exception:
            pass
        raise


def _snapshot_root() -> Path:
    return _state_dir() / "ledger_snapshot"


def _make_snapshot(src: Path) -> dict:
    """원장 db/-wal/-shm 파일 복사 — writer 와 경합해도 쓸 수 있는 유일한 경로.

    복사 순서: db → -wal → -shm. 새 세대 디렉토리에 쓰고, 끝나면 그 디렉토리를 그대로 쓴다
    (기존 사본을 덮어쓰지 않으므로 읽는 중인 사본이 바뀌지 않는다).
    """
    root = _snapshot_root()
    root.mkdir(parents=True, exist_ok=True)
    gen = root / ("gen_%d" % int(time.time() * 1000))
    gen.mkdir(parents=True, exist_ok=True)
    dst = gen / "knowledge.db"
    for suf in ("", "-wal", "-shm"):
        s = Path(str(src) + suf)
        if not s.exists():
            continue
        shutil.copy2(str(s), str(dst) + suf)
    c = _open_ro_probe(dst)
    c.close()
    gens = sorted([p for p in root.glob("gen_*") if p.is_dir()], key=lambda p: p.name)
    for old in gens[:-2]:                      # 원장 185MB × N 방지 — 최근 2세대만 보관
        shutil.rmtree(str(old), ignore_errors=True)
    return {"db": str(dst), "gen": gen.name, "at": time.time()}


def _latest_snapshot():
    root = _snapshot_root()
    try:
        gens = sorted([p for p in root.glob("gen_*") if p.is_dir()],
                      key=lambda p: p.name, reverse=True)
    except Exception:
        return None
    for g in gens:
        p = g / "knowledge.db"
        try:
            if p.exists():
                return {"db": str(p), "gen": g.name, "at": p.stat().st_mtime}
        except OSError:
            continue
    return None


def _ledger_mtime_age():
    try:
        return round(time.time() - UP_LEDGER.stat().st_mtime, 1)
    except OSError:
        return None


def ledger_connect():
    """공유 원장 연결 (conn, info) — 한 발동에서 한 번만 열고 모든 블록이 재사용한다.

    info = {mode, attempts, waited_ms, query_status, error_code, error_name, error_text,
            data_age_sec, snapshot_at, snapshot_gen, ledger_mtime_age_sec}
    query_status: ok | ok_after_retry | snapshot | stale_snapshot | query_error
    """
    key = str(UP_LEDGER)
    if key in _LEDGER_CACHE:
        return _LEDGER_CACHE[key]
    info = {"mode": None, "attempts": 0, "waited_ms": 0, "retry_wait_ms": 0, "snapshot_ms": None,
            "query_status": None,
            "error_code": None, "error_name": None, "error_text": None,
            "data_age_sec": None, "snapshot_at": None, "snapshot_gen": None,
            "ledger_mtime_age_sec": _ledger_mtime_age()}
    t0 = time.monotonic()
    errs = []
    if not UP_LEDGER.exists():
        info.update(mode="missing", query_status="query_error", error_code="db_missing",
                    error_name="db_missing", error_text="ledger file not found")
        _LEDGER_CACHE[key] = (None, info)
        return _LEDGER_CACHE[key]
    # ①② 직접 조회 + 유한 재시도 — 남은 예산을 **시도 전에** 계산해 한 번의 대기가 상한을 넘지 않게 한다
    for i in range(LEDGER_ATTEMPTS):
        remaining = LEDGER_MAX_WAIT_S - (time.monotonic() - t0)
        if i > 0 and remaining <= 0.05:
            break
        info["attempts"] = i + 1
        try:
            conn = _open_ro_probe(UP_LEDGER, timeout=max(0.3, min(LEDGER_OPEN_TIMEOUT_S, remaining)))
            info.update(mode="ro", data_age_sec=0.0,
                        query_status=("ok" if i == 0 else "ok_after_retry"))
            info["waited_ms"] = int((time.monotonic() - t0) * 1000)
            _LEDGER_CACHE[key] = (conn, info)
            return _LEDGER_CACHE[key]
        except Exception as exc:                      # noqa: BLE001 — 실패는 기록하고 다음 경로
            errs.append(_err_fields(exc))
            info.update(errs[-1])
            waited = time.monotonic() - t0
            if waited >= LEDGER_MAX_WAIT_S:
                break
            time.sleep(min(LEDGER_BACKOFF[min(i, len(LEDGER_BACKOFF) - 1)],
                           max(0.0, LEDGER_MAX_WAIT_S - waited)))
    retry_ms = int((time.monotonic() - t0) * 1000)
    info["retry_wait_ms"] = retry_ms
    locked = info.get("error_code") in (5, 6, 261, 517)
    cached = _latest_snapshot()
    cached_age = (max(0.0, time.time() - cached["at"]) if cached else None)

    def _use_cached(why):
        if not cached or cached_age is None or cached_age > LEDGER_SNAPSHOT_TTL_S:
            return None
        try:
            conn = _open_ro_probe(cached["db"])
            info.update(mode="snapshot_cache", query_status="stale_snapshot",
                        snapshot_at=iso(_dt(cached["at"])), snapshot_gen=cached["gen"],
                        data_age_sec=round(cached_age, 1), cache_reason=why,
                        waited_ms=int((time.monotonic() - t0) * 1000))
            _LEDGER_CACHE[key] = (conn, info)
            return conn
        except Exception as exc:                      # noqa: BLE001 — 깨진 사본은 쓰지 않는다
            info["snapshot_error"] = "cache: %s: %s" % (type(exc).__name__, str(exc)[:200])
            return None

    # ③-a 원장이 **잠겨** 있거나, 최근(재사용 창) 사본이 있으면 새 사본을 뜨지 않는다
    #    (잠금 중 185MB 복사는 느리고 중간 상태일 수 있고, 회차마다 복사하면 예산을 다 쓴다)
    if locked or (cached_age is not None and cached_age <= LEDGER_SNAPSHOT_REUSE_S):
        if _use_cached("locked" if locked else "reuse_window") is not None:
            return _LEDGER_CACHE[key]
    # ③-b 새 일관 사본 — 원장이 놀고 있으면(읽기전용 디렉토리·-shm 없음) 이 경로가 빠르고 정확하다
    t_snap = time.monotonic()
    try:
        snap = _make_snapshot(UP_LEDGER)
        conn = _open_ro_probe(snap["db"])
        # 2026-12-05 정정: 사본의 나이는 '사본을 뜬 뒤 흐른 시간'(항상 0)이 아니라
        #   원장이 마지막으로 쓰인 뒤 흐른 시간이다. 0.0 을 그대로 두면 소비자가 이를
        #   '살아있는 원장 직접 조회'로 읽는다(15:49 error 14 · snapshot_copy · data_age 0.0 사례).
        _copy_age = (info.get("ledger_mtime_age_sec") or 0.0) + (time.monotonic() - t0)
        info.update(mode="snapshot_copy", query_status="snapshot",
                    snapshot_at=iso(_dt(snap["at"])), snapshot_gen=snap["gen"],
                    data_age_sec=round(max(0.0, _copy_age), 1),
                    snapshot_ms=int((time.monotonic() - t_snap) * 1000),
                    waited_ms=int((time.monotonic() - t0) * 1000))
        _LEDGER_CACHE[key] = (conn, info)
        return _LEDGER_CACHE[key]
    except Exception as exc:                          # noqa: BLE001
        info["snapshot_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:200])
        info["snapshot_ms"] = int((time.monotonic() - t_snap) * 1000)
    # ④ 직전 정상 사본(TTL 이내) — 얼마나 느린 값인지 data_age_sec 로 밝힌다
    if not locked and _use_cached("copy_failed") is not None:
        return _LEDGER_CACHE[key]
    if cached_age is not None and cached_age > LEDGER_SNAPSHOT_TTL_S:
        info["snapshot_stale_rejected_age_sec"] = round(cached_age, 1)
    info.update(mode="failed", query_status="query_error", data_age_sec=None,
                waited_ms=int((time.monotonic() - t0) * 1000))
    _LEDGER_CACHE[key] = (None, info)
    return _LEDGER_CACHE[key]


def ledger_close():
    """공유 연결을 닫고 캐시를 비운다(테스트·재조회용). 빌드 프로세스는 끝나면 어차피 종료된다."""
    for key, (conn, _info) in list(_LEDGER_CACHE.items()):
        try:
            if conn is not None:
                conn.close()
        except Exception:
            pass
        _LEDGER_CACHE.pop(key, None)


def _metrics_source(led: dict) -> str:
    """원장 지표의 출처 — 'live' 는 직접(mode=ro) 읽었을 때만이다.

    2026-12-05 정정: 예전에는 data_age_sec==0.0 을 live 로 판정했다. 그런데
    snapshot_copy 의 나이는 사본을 뜬 시각 기준이라 항상 0.0 으로 반올림돼,
    error 14 로 사본을 읽은 회차까지 live 로 게시됐다(당일 93/100).
    """
    mode = (led or {}).get("mode")
    if mode == "ro":
        return "live"
    if mode in ("snapshot_copy", "snapshot_cache"):
        return "snapshot"
    return "unknown"


def ledger_query_state(mkt, led, override=None):
    """한 시장의 조회 상태 — 실행 시각·상태·지연·직전 정상시각을 **따로** 기록한다."""
    code = MARKET_CODE[mkt]
    st = (_read_ledger_state().get("markets") or {}).get(code) or {}
    lge = st.get("last_good_epoch")
    return {
        "query_attempt_at": iso(),
        "query_status": override or led.get("query_status"),
        "last_good_at": st.get("last_good_at") or led.get("last_good_at"),
        "last_good_age_sec": (round(time.time() - lge, 1) if lge else None),
        "error_code": led.get("error_code"),
        "error_name": led.get("error_name"),
        "error_text": (led.get("error_text") or None),
        "data_age_sec": led.get("data_age_sec"),
        "attempts": led.get("attempts"),
        "waited_ms": led.get("waited_ms"),
        "retry_wait_ms": led.get("retry_wait_ms"),
        "snapshot_ms": led.get("snapshot_ms"),
        "read_mode": led.get("mode"),
        "snapshot_at": led.get("snapshot_at"),
        "snapshot_gen": led.get("snapshot_gen"),
        "ledger_mtime_age_sec": led.get("ledger_mtime_age_sec"),
        "definition": ("query_attempt_at=이번 조회 시각 · last_good_at=이 시장의 마지막 **정상** 조회 시각 · "
                       "data_age_sec=읽은 사본이 얼마나 느린 값인지(0=살아있는 원장 직접) · "
                       "query_error 일 때 현재 지표는 null(미측정)이고 0이 아니다."),
    }


def ledger_note_good(mkt, sh):
    """정상 조회 → 시장별 last_good 기록(다음 실패 때 '직전 정상값 + 시각'을 내기 위해)."""
    if not sh or sh.get("query_error"):
        return
    if str(sh.get("status") or "") not in ("measured", "registered_no_signal", "registered_late_only",
                                           "registered_pending_label", "registered_no_signal_table"):
        return
    st = _read_ledger_state()
    st.setdefault("markets", {})[MARKET_CODE[mkt]] = {
        "last_good_at": iso(), "last_good_epoch": time.time(),
        "values": {k: sh.get(k) for k in (
            "status", "signals_recorded", "signals_prospective", "labelled", "tp", "fp",
            "censored", "pending", "precision", "precision_worst", "latency_exact_count",
            "latency_assumed_count", "median_staleness_sec", "signals_historical_replay",
            "signals_late_observation", "signals_catch_up_window", "time_range")},
    }
    st["updated_at"] = iso()
    _write_ledger_state(st)


def ledger_last_good(mkt):
    st = (_read_ledger_state().get("markets") or {}).get(MARKET_CODE[mkt]) or {}
    if not st.get("values"):
        return None
    lge = st.get("last_good_epoch")
    return dict(last_good_at=st.get("last_good_at"),
                data_age_sec=(round(time.time() - lge, 1) if lge else None),
                values=st["values"],
                note="직전 **정상** 조회값과 그 시각 — 현재 값이 아니므로 성과 지표로 쓰지 않는다")


def ledger_read_block():
    """문서 상단의 원장 읽기 상태(한 파일 공유)."""
    conn, led = ledger_connect()
    out = dict(led)
    out["query_attempt_at"] = iso()
    out["last_good_at"] = _read_ledger_state().get("updated_at")
    out["target"] = UP_LEDGER.name
    out["ok"] = bool(conn is not None and led.get("query_status") in
                     ("ok", "ok_after_retry", "snapshot", "stale_snapshot"))
    out["isolation"] = ("이 블록은 원장 한 파일의 읽기 상태다. 시장별 상태는 markets.*.shadow_query 에 따로 있다"
                        "(세 시장이 같은 파일을 읽으므로 실패도 함께 난다).")
    return out


def _ro_db(path):
    """(하위 호환) 단순 mode=ro 연결 — 원장은 ledger_connect() 를 쓴다."""
    try:
        return _open_ro_probe(path)
    except sqlite3.Error:
        return None



def _query_retry(c, sql, args=(), tries=3, sleep_s=0.4):
    """읽기 전용 조회 재시도 — 잠금/임시파일 경합은 짧은 재시도로 대개 풀린다."""
    last = None
    for i in range(max(1, int(tries))):
        try:
            return c.execute(sql, args).fetchall()
        except sqlite3.OperationalError as exc:
            last = exc
            time.sleep(sleep_s * (i + 1))
    if last is not None:
        raise last
    raise sqlite3.OperationalError("query failed")


SHADOW_SIGNAL_COLS = ("prod_id", "symbol", "bar_ts", "first_received_ts", "decision_at",
                      "staleness_sec", "lab", "censored", "settled_at", "net_pct",
                      "fwd_max_pct", "price_gain_err_pct", "source", "status",
                      "capture_class", "collector_received_at", "bar_close_at", "event_at")


def _tables(conn, strict=False):
    try:
        return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    except sqlite3.Error:
        if strict:
            raise
        return set()


def shadow_block(mkt):
    """프리레그istered Shadow — 60분 내 +5% 도달(TP)·미도달(FP)·검열(censored)을 따로 센다.

    source_ledger: knowledge.db 의 `prod_shadow`(등록) / `prod_signals`(신호·라벨).
    · TP = lab 1 (신호봉 종가 기준 60분 안에 +5% 터치)
    · FP = lab 0 (60분 창 안에 미도달)
    · censored = 창 미완결·세션 경계·데이터 공백
    · latency_exact_count = `first_received_ts`(실제 수신 시각)가 기록된 live 신호 수
    """
    code = MARKET_CODE[mkt]
    out = {
        "registered": None, "registered_statuses": {}, "prod_ids": [],
        "signals_prospective": None, "signals_historical_replay": None,
        "labelled": None, "tp": None, "fp": None, "censored": None,
        "pending": None,
        "precision": None, "precision_worst": None,
        "latency_exact_count": None, "latency_assumed_count": None,
        "median_staleness_sec": None, "median_price_gain_err_pct": None,
        "signal_ids": [], "time_range": None,
        "source_ledger": "knowledge.db:prod_shadow(등록)/prod_signals(신호·라벨)",
        "denominator": {
            "precision": "TP / (TP+FP) — 라벨 확정(labelled)만 분모",
            "precision_worst": "TP / (prospective signals) — 검열을 전부 오탐으로 가정한 보수적 하한",
            "censored": "prospective − labelled",
            "pending": "prospective − labelled − censored (창 미완결)",
            "latency_exact": "source='live' 이고 collector_received_at(수집기 봉별 수신 시각)이 있는 신호",
            "latency_assumed": "수집기 수신 시각이 없어 entry_available_at(다음 봉 마감)만 파생값으로 쓰는 신호",
        },
        "status": None,
    }
    c, led = ledger_connect()               # 46차 P0-B: 공유 원장 연결(재시도·사본 스냅숏·지연 기록)
    if not UP_LEDGER.exists():
        out["status"] = "ledger_missing"
        out["shadow_query"] = ledger_query_state(mkt, led, "query_error")
        return out
    if c is None:
        # 조회 실패 — **0 이 아니고 성과도 아니다**. 지표는 null 로 두고 원인을 그대로 남긴다.
        out["status"] = "query_error"
        out["query_error"] = True
        out["shadow_query"] = ledger_query_state(mkt, led, "query_error")
        out["shadow_last_good"] = ledger_last_good(mkt)
        out["shadow_metrics_source"] = "unavailable"
        out["error_detail"] = dict(
            exc_type="OperationalError", message=led.get("error_text") or "ledger read failed",
            error_code=led.get("error_code"), error_name=led.get("error_name"),
            attempts=led.get("attempts"), waited_ms=led.get("waited_ms"),
            read_mode=led.get("mode"), snapshot_error=led.get("snapshot_error"),
            db="knowledge.db", table="prod_signals",
            note="지표는 null(미측정) — 0(실제 0건)과 구분한다. 조회 실패를 정상으로 표시하지 않는다.")
        for _k in ("signals_recorded", "signals_prospective", "labelled", "tp", "fp", "censored",
                   "pending", "precision", "precision_worst", "median_staleness_sec",
                   "median_price_gain_err_pct", "late_labelled", "late_tp", "late_fp",
                   "late_net_mean", "late_price_gain_mae", "prospective_staleness_max_sec"):
            out[_k] = None
        return out
    sql = "SELECT name FROM sqlite_master WHERE type='table'"
    try:
        tabs = _tables(c, strict=True)      # 40차: 스키마 조회가 잠기면 not_implemented가 아니라 오류로 남긴다
        if "prod_shadow" not in tabs:
            out["status"] = "not_implemented"
            return out
        sql = ("SELECT prod_id, rule_id, status, registered_at, shadow_start_ts, data_cutoff_ts"
               " FROM prod_shadow WHERE market=?")
        regs = _query_retry(c, sql, (code,))
        out["registered"] = len(regs)
        out["registered_statuses"] = dict(Counter(r[2] for r in regs))
        out["prod_ids"] = [r[0] for r in regs]
        if "prod_signals" not in tabs:
            out["status"] = "registered_no_signal_table"
            return out
        # 40차 P0-3: 열 구성은 **DB 스키마에서 확인**하고 없는 열은 NULL 로 채운다.
        #   (예전 스키마 원장·부분 마이그레이션에서 `no such column` 이 나면 블록 전체가 0 으로 보였다.)
        have = {x[1] for x in c.execute("PRAGMA table_info(prod_signals)")}
        missing_cols = [n for n in SHADOW_SIGNAL_COLS if n not in have]
        expr = ", ".join(n if n in have else "NULL" for n in SHADOW_SIGNAL_COLS)
        sql = "SELECT %s FROM prod_signals WHERE market=? ORDER BY bar_ts" % expr
        out["schema"] = dict(columns_present=sorted(have)[:40], columns_missing=missing_cols,
                             table="prod_signals", db="knowledge.db")
        rows = _query_retry(c, sql, (code,))
        ids = {r[0] for r in regs}
        mine = [r for r in rows if r[0] in ids] if ids else list(rows)
        live = [r for r in mine if (r[12] or "live") == "live"]
        replay = [r for r in mine if (r[12] or "") in ("replay", "history", "backfill")]
        # 31차 P0-3 / 32차 P0-1·P0-2: `prospective` 는 **사전포착 등급만** 센다.
        #   capture_class 가 없는 옛 행은 status!='expired' 로 보수 폴백한다(0으로 채우지 않음).
        def cls(r):
            c_ = r[14]
            if c_:
                return c_
            return "prospective_early_capture" if (r[13] or "signal") != "expired" else "late_observation"
        pros = [r for r in live if cls(r) == "prospective_early_capture"]
        late = [r for r in live if cls(r) == "late_observation"]
        catch = [r for r in live if cls(r) == "catch_up_window"]
        blocked = [r for r in live if cls(r) == "blocked_by_cutoff_gate"]
        out["signals_recorded"] = len(live)
        out["signals_prospective"] = len(pros)
        out["signals_historical_replay"] = len(replay)
        out["signals_late_observation"] = len(late)
        out["signals_catch_up_window"] = len(catch)
        out["signals_blocked_by_cutoff_gate"] = len(blocked)
        out["capture_classes"] = dict(Counter(cls(r) for r in live))
        out["prospective_definition"] = ("capture_class='prospective_early_capture' 만. "
                                         "late_observation(늦은 관측)·catch_up_window(등록 이전 봉)·"
                                         "blocked_by_cutoff_gate(WAL 게이트 unknown/pause)는 제외한다.")
        lab = [r for r in pros if r[6] is not None]
        cens = [r for r in pros if int(r[7] or 0) == 1]
        tp = [r for r in lab if int(r[6]) == 1]
        fp = [r for r in lab if int(r[6]) == 0]
        exact = [r for r in pros if r[15] is not None]
        # 전체(늦은 관측 포함) 라벨은 참고용으로 따로 남긴다 — 섞지 않는다.
        lab_all = [r for r in live if r[6] is not None]
        out.update(labelled=len(lab), tp=len(tp), fp=len(fp), censored=len(cens),
                   latency_exact_count=len(exact),
                   latency_assumed_count=len(pros) - len(exact),
                   pending=len(pros) - len(lab) - len(cens),
                   labelled_including_late=len(lab_all),
                   tp_including_late=int(sum(1 for r in lab_all if int(r[6]) == 1)),
                   tp_including_late_ids=["%s:%s:%s" % (r[0], r[1], r[2]) for r in lab_all if int(r[6]) == 1][:24])
        out["precision"] = (round(len(tp) / len(lab), 4) if lab else None)
        out["precision_worst"] = (round(len(tp) / len(pros), 4) if pros else None)
        st = sorted(int(r[5]) for r in pros if r[5] is not None)
        if st:
            out["median_staleness_sec"] = st[len(st) // 2]
        errs = sorted(abs(float(r[11])) for r in pros if r[11] is not None)
        if errs:
            out["median_price_gain_err_pct"] = round(errs[len(errs) // 2], 4)
        out["signal_ids"] = ["%s:%s:%s" % (r[0], r[1], r[2]) for r in pros[:24]]
        out["time_range"] = ([min(int(r[2]) for r in pros), max(int(r[2]) for r in pros)] if pros else None)
        # ── 늦은 관측 원장(late_observation + catch_up_window)의 라벨 통계 — 참고용, 분모 분리 ──
        late_all = late + catch
        late_lab = [r for r in late_all if r[6] is not None]
        late_net = [float(r[9]) for r in late_lab if r[9] is not None]
        late_mae = [abs(float(r[11])) for r in late_all if r[11] is not None]
        out.update(late_labelled=len(late_lab),
                   late_tp=int(sum(1 for r in late_lab if int(r[6]) == 1)),
                   late_fp=int(sum(1 for r in late_lab if int(r[6]) == 0)),
                   late_net_mean=(round(sum(late_net) / len(late_net), 4) if late_net else None),
                   late_price_gain_mae=(round(sum(late_mae) / len(late_mae), 4) if late_mae else None),
                   late_denominator="late_observation + catch_up_window (prospective 분모와 분리)")
        out["status"] = ("measured" if pros and lab else
                         ("registered_no_signal" if not live else
                          ("registered_late_only" if not pros else "registered_pending_label")))
    except sqlite3.Error as exc:
        # 40차 P0-3: 조회가 실패하면 **성과를 0 으로 만들지 않는다** — 상태를 error 로 두고
        #   지표는 None(미측정)으로 남긴다. 실제 예외·SQL·스키마를 함께 싫어 진단 가능하게 한다.
        out["status"] = "query_error"
        out["shadow_query"] = ledger_query_state(mkt, led, "query_error")
        out["shadow_last_good"] = ledger_last_good(mkt)
        out["shadow_metrics_source"] = "unavailable"
        out["error_detail"] = dict(
            exc_type=type(exc).__name__, message=str(exc)[:400],
            sql=locals().get("sql"), db="knowledge.db", table="prod_signals",
            columns=list(SHADOW_SIGNAL_COLS),
            # 41차 P1-A: 코드·확장코드·파일권한/WAL·연결모드·경합 프로세스·환경을 같은 묶음으로 남긴다.
            diag=SD.diagnose(exc, db_path=UP_LEDGER, sql=locals().get("sql"),
                             phase="monitor.shadow_block", table="prod_signals"),
            note="지표는 null(미측정) — 0(실제 0건)과 구분한다. 원장이 잠겼거나 스키마가 다를 때 난다.")
        out["query_error"] = True
        for _k in ("signals_recorded", "signals_prospective", "labelled", "tp", "fp", "censored",
                   "pending", "precision", "precision_worst", "median_staleness_sec",
                   "median_price_gain_err_pct", "late_labelled", "late_tp", "late_fp",
                   "late_net_mean", "late_price_gain_mae", "prospective_staleness_max_sec"):
            out[_k] = None
    else:
        # 정상 경로 — 이 시장의 last_good 를 시각과 함께 남긴다(다음 실패 때 인용 근거).
        # 2026-12-05 정정: 'live' 판정은 나이(0.0)가 아니라 읽은 경로(mode)로 한다.
        #   snapshot_copy 도 data_age 가 0.0 으로 반올림돼 'live'로 표기되던 오표기(93/100).
        out["shadow_metrics_source"] = _metrics_source(led)
        ledger_note_good(mkt, out)          # 먼저 기록하고, 그 시각을 상태에 함께 싣는다
        out["shadow_query"] = ledger_query_state(mkt, led)
    return out


# ─────────────────────────────────────────────── 후보(candidate) 공통 스키마
def candidates_block(mkt, lab):
    """`candidate_count` 혼용 해소 — 원시 후보 행/가설/DEV·VAL 통과/동결/프로스펙티브 등록/기각."""
    code = MARKET_CODE[mkt]
    prov = (lab or {}).get("provenance") or {}
    out = {
        "raw_lab_candidate_rows": (lab or {}).get("n_candidates"),
        "hypotheses_tested": None, "trials_total": None,
        "dev_pass": None, "val_pass": None,
        "frozen_candidate_count": None, "prospective_shadow_registered": None,
        "rejected_count": None,
        "data_cutoff": prov.get("data_cutoff"),
        "protocol_version": protocol()["version"],
        "generation_id": None,
        "experiment_sha": prov.get("code_sha") or prov.get("feature_version"),
        "denominator": {
            "raw_lab_candidate_rows": "연구 랩·패널의 원시 후보 '행' 수(가설 수가 아니다)",
            "hypotheses_tested": "서로 다른 가설(candidate_key) 수",
            "trials_total": "가설×실행 회차(candidate_trials 행) 수",
            "dev_pass": "DEV 게이트를 통과한 가설 수",
            "val_pass": "VAL 검증까지 통과한 가설 수",
            "frozen_candidate_count": "원장에 동결된 후보 수(strategy_registry/candidate_trials)",
            "prospective_shadow_registered": "프로스펙티브 Shadow 로 등록된 규칙 수(prod_shadow)",
            "rejected_count": "기각된 가설 판정 수",
        },
        "source_ledger": "knowledge.db:candidate_trials/research_generations/strategy_registry"
                         " + strategy_lab_*.json",
        "null_means": "미측정(모름)", "zero_means": "실제로 0",
    }
    if not UP_LEDGER.exists():
        return out
    c, led = ledger_connect()
    if c is None:
        out["read_error"] = dict(error_code=led.get("error_code"), read_mode=led.get("mode"),
                                 note="원장 조회 실패 — 후보 수치는 null(미측정)이며 0이 아니다")
        return out
    try:
        tabs = _tables(c)
        if "candidate_trials" in tabs:
            row = c.execute("SELECT COUNT(*), COUNT(DISTINCT candidate_key) FROM candidate_trials"
                            " WHERE market=?", (code,)).fetchone()
            if int(row[0] or 0) > 0:
                out["trials_total"], out["hypotheses_tested"] = int(row[0]), int(row[1])
                v = dict(c.execute("SELECT verdict, COUNT(*) FROM candidate_trials WHERE market=?"
                                   " GROUP BY verdict", (code,)).fetchall())
                out["dev_pass"] = int(v.get("dev_pass") or 0)
                out["val_pass"] = int(v.get("val_pass") or 0)
                out["rejected_count"] = int(sum(n for k, n in v.items()
                                                if str(k).startswith("rejected")))
            else:
                # 이 시장은 이 원장에 가설 판정이 없다(US 는 별도 랩). 0 이 아니라 **미측정(null)**.
                out["denominator"]["note_" + code.lower()] = (
                    "knowledge.db candidate_trials 에 이 시장 행이 없다 — 가설 수 미집계(null)")
        if "research_generations" in tabs:
            row = c.execute("SELECT generation_id, created_at, COALESCE(n_frozen,0), run_key"
                            " FROM research_generations WHERE market=? ORDER BY gen DESC LIMIT 1",
                            (code,)).fetchone()
            if row:
                out["generation_id"] = row[0]
                out["frozen_candidate_count"] = int(row[2])
                out["experiment_sha"] = out["experiment_sha"] or row[3]
        if "prod_shadow" in tabs:
            out["prospective_shadow_registered"] = int(c.execute(
                "SELECT COUNT(*) FROM prod_shadow WHERE market=?", (code,)).fetchone()[0])
        if "strategy_registry" in tabs:
            st = dict(c.execute("SELECT status, COUNT(*) FROM strategy_registry WHERE market=?"
                                " GROUP BY status", (code,)).fetchall())
            if st.get("frozen") is not None and out["frozen_candidate_count"] is None:
                out["frozen_candidate_count"] = int(st.get("frozen") or 0)
    except sqlite3.Error as exc:
        out["read_error"] = dict(_err_fields(exc), note="원장 조회 실패 — 수치는 null(미측정)")
    if out["generation_id"] is None and prov.get("experiment_id"):
        out["generation_id"] = prov.get("experiment_id")
    return out


def _cc_prov(facts):
    """봉 수·봉 구간의 **측정 방식**을 수치와 함께 실어 보낸다(93차).

    `candle_count` 한 숫자만 있으면 독자가 COUNT(*) 인지 rowid 근사인지, 언제 확인됐는지 알 수 없다.
    """
    keys = ("candle_count_method", "candle_count_query", "candle_count_verified_at",
            "candle_count_verified_age_sec", "candle_count_equals_count_star", "candle_count_note",
            # 94차 #20171 3항: 참고값 라벨·무효화 사유·파일 신원을 게시물에 함께 싣는다.
            "candle_count_label", "candle_count_verified_invalidated",
            "candle_count_verified_invalidate_reason", "candle_count_verified_invalidated_at",
            # 97차 0031 후속(2026-11-28): 검증값을 **어느 파일**에서 쟀는지(원본/스냅숏/복제본)를 싣는다.
            #   복제본에서 잰 값이 라이브 값처럼 보이던 사고를 게시물에서 바로 보이게 한다.
            "candle_count_verified_target", "candle_count_verified_for_source",
            "candle_count_verified_read_file", "candle_count_verified_identity_matches_source",
            "candle_count_verified_rows",
            "db_identity_now",
            "candle_window_method", "candle_window_measured_at", "candle_window_age_sec",
            "candle_window_seconds", "candle_window_budget_s", "candle_window_error",
            "candle_window_stale", "candle_window_note", "rowid_max")
    return {k: (facts or {}).get(k) for k in keys if (facts or {}).get(k) is not None}


def up_research():
    """업비트 자가발전 원장(rotation_runs·research_generations·strategy_registry)."""
    r = {}
    facts = db_facts("upbit")
    fwd = forward_block("upbit")
    lab = load(LAB["upbit"]) or {}
    sh = shadow_block("upbit")
    cand = candidates_block("upbit", lab)
    r.update(dict(
        data_cutoff=facts.get("last_candle"),
        last_complete_session=(facts.get("last_candle") or "")[:10] or None,
        candle_count=facts.get("candle_count"),
        candle_count_provenance=_cc_prov(facts),
        universe=facts.get("universe"),
        source_id=facts.get("source_id"),
        collector_errors=facts.get("collector_errors"),
    ))
    gen_id = status = last_success = last_err = None
    trials = None
    if UP_LEDGER.exists():
        try:
            c, _led = ledger_connect()
            if c is None:
                raise sqlite3.OperationalError("ledger_unreadable")
            err_at = None
            try:
                row = c.execute("select generation_id, data_sig, created_at from research_generations"
                                " order by gen desc limit 1").fetchone()
                if row:
                    gen_id = row[0]
                    last_success = row[2]
                run = c.execute("select status, started_at, finished_at, note from rotation_runs"
                                " order by started_at desc limit 1").fetchone()
                if run:
                    status = "rotation:%s" % run[0]
                    errs = c.execute("select exc_type, failed_at from rotation_errors"
                                     " order by id desc limit 1").fetchone()
                    if errs:
                        last_err, err_at = errs[0], errs[1]
                trials = c.execute("select count(*) from candidate_trials").fetchone()[0]
            except sqlite3.Error:
                pass
        except Exception as exc:
            last_err = type(exc).__name__
    r.update(dict(
        generation_id=gen_id,
        research_status=(status or "not_implemented"),
        last_success=last_success,   # 하위 호환(계약 유지) — 뜻은 아래 last_success_meaning
        last_error_type=last_err,
        last_error_at=locals().get("err_at"),
        code_sha=code_sha(RES / "auto_researcher.py", RES / "generation_rotation.py"),
    ))
    r.update(timestamp_split("upbit", legacy=last_success,
                             legacy_meaning="업비트 기준: 마지막 **새 세대 등록**(research_generations.created_at). "
                                            "정규 회차가 no_new_data 로 정상 완료해도 새 세대가 없으면 전진하지 않는다."))
    _apply_split(r, fwd, sh, cand, trials_total=trials)
    r.update(dict(
        lab=dict(experiment_id=(lab.get("provenance") or {}).get("experiment_id"),
                 data_cutoff=(lab.get("provenance") or {}).get("data_cutoff"),
                 complete=lab.get("complete"), n_candidates=lab.get("n_candidates"),
                 sessions=len((lab.get("meta") or {}).get("days") or [])),
    ))
    return r


# ── 42차 P1-C: '마지막 성공' 한 칸에 서로 다른 사건을 섞지 않는다.
#   원인: up_research 의 `last_success` 는 **research_generations.created_at** 이었다.
#   06:38 정규 회차가 정상(no_new_data, new=393)이어도 새 세대가 없으면 값이 04:37 에 멈춘다.
#   GitHub status.json 이 그 값을 그대로 실어 보내 "06:38 정상 회차 vs last_success=04:37"이 됐다.
COLLECT_CURSOR = {
    "upbit": SA / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json",
    "kr": SA / "🇰🇷-한국주식-패턴-분석" / "state" / "collector_cursor.json",
    "us": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "collector_cursor.json",
}
TS_SEMANTICS = {
    "last_success": "하위 호환 필드. 시장마다 뜻이 다르다(UP=마지막 새 세대 등록, KR=일간 트랙 마지막 실행, US=lab 데이터 컷오프). 새 코드는 아래 분리 필드를 쓴다.",
    "last_collect_success": "수집기가 자기 state/cursor 에 마지막 실행을 남긴 시각(운영 1분봉 수집 성공).",
    "last_ingest_success": "회차가 적재를 끝내고 평가 단계에 도달한 마지막 시각(run_status=completed|no_new_data). no_new_data 도 적재는 성공했다.",
    "last_eval_success": "272 격자를 실제로 평가해 끝낸 마지막 시각(run_status=completed). no_new_data 는 여기에 들어가지 않는다.",
    "last_generation_rotation": "research_generations 에 새 세대가 등록된 마지막 시각(= 옛 last_success 의 UP 값).",
    "last_partial_checkpoint": "재개가 필요한 체크포인트(partial_checkpoint)를 남긴 마지막 회차 시각.",
    "last_error": "rotation_errors 에 마지막으로 남은 예외 시각.",
    "last_error_recovery": "그 예외 **이후** 처음으로 정상(completed|no_new_data) 회차가 끝난 시각. 없으면 null(복구 안 됨).",
    "last_new_hypothesis_validation": "새 가설을 실제로 평가해 통과(passed>0)를 낸 마지막 회차. no_new_data 는 새 검증 성공이 아니다.",
}


def timestamp_split(mkt, legacy=None, legacy_meaning=None):
    """42차 P1-C — 수집·적재·평가·세대·부분체크포인트·오류/복구·가설검증 시각을 분리한다.

    읽기 전용(mode=ro). 실패하면 그 필드만 None 으로 두고 모니터는 계속 돈다.
    """
    code = MARKET_CODE[mkt]
    cur = load(COLLECT_CURSOR.get(mkt)) or {}
    out = dict(last_collect_success=cur.get("last_run_at"), last_ingest_success=None,
               last_eval_success=None, last_generation_rotation=None,
               last_partial_checkpoint=None, last_error=None, last_error_recovery=None,
               last_new_hypothesis_validation=None,
               no_new_data_rounds_not_counted=None,
               timestamp_semantics=TS_SEMANTICS, last_success_meaning=(legacy_meaning or TS_SEMANTICS["last_success"]))
    if out["last_collect_success"]:
        out["last_collect_success_meaning"] = "collector_cursor.last_run_at (%s)" % COLLECT_CURSOR[mkt].name
    if not UP_LEDGER.exists():
        out["source"] = "ledger_missing"
        return out
    try:
        c, led = ledger_connect()
        if c is None:
            out["source"] = "ledger_unreadable"
            out["read_error"] = dict(error_code=led.get("error_code"), error_name=led.get("error_name"),
                                     read_mode=led.get("mode"))
            return out
        try:
            def one(sql, args=()):
                try:
                    r = c.execute(sql, args).fetchone()
                    return (r[0] if r else None)
                except sqlite3.Error:
                    return None
            out["last_ingest_success"] = one(
                "select max(finished_at) from rotation_runs where market=? and"
                " coalesce(run_status,status) in ('completed','no_new_data')", (code,))
            out["last_eval_success"] = one(
                "select max(finished_at) from rotation_runs where market=? and"
                " coalesce(run_status,status)='completed'", (code,))
            out["last_generation_rotation"] = one(
                "select max(created_at) from research_generations where market=?", (code,))
            out["last_partial_checkpoint"] = one(
                "select max(started_at) from rotation_runs where market=? and"
                " checkpoint_status='partial_checkpoint'", (code,))
            out["last_error"] = one(
                "select max(failed_at) from rotation_errors where market=?", (code,))
            if out["last_error"]:
                out["last_error_recovery"] = one(
                    "select min(finished_at) from rotation_runs where market=? and finished_at>? and"
                    " coalesce(run_status,status) in ('completed','no_new_data')",
                    (code, out["last_error"]))
                out["recovered"] = out["last_error_recovery"] is not None
            out["last_new_hypothesis_validation"] = one(
                "select max(finished_at) from rotation_runs where market=? and"
                " coalesce(run_status,status)='completed' and coalesce(passed,0)>0", (code,))
            out["no_new_data_rounds_not_counted"] = one(
                "select count(*) from rotation_runs where market=? and"
                " coalesce(run_status,status)='no_new_data'", (code,))
            out["last_round"] = one(
                "select max(started_at) from rotation_runs where market=?", (code,))
            out["source"] = "rotation_runs·rotation_errors·research_generations (mode=ro)"
            out["read_mode"] = led.get("mode")
        except sqlite3.Error as exc:
            out["source"] = "error:%s" % type(exc).__name__
    except Exception as exc:  # noqa: BLE001 — 모니터는 어떤 경우에도 죽지 않는다
        out["source"] = "error:%s" % type(exc).__name__
    out["legacy_last_success"] = legacy
    return out


def _apply_split(r, fwd, sh, cand, trials_total=None):
    """공통 스키마 — forward / research_shadow / candidates 를 3시장 모두 같은 모양으로 싣는다."""
    prot = protocol()
    r.update(dict(
        schema_version=SCHEMA_VERSION,
        protocol_version=prot["version"],
        protocol_hash=prot["hash"],
        # ── 전진검증 (실시간 가상 체결) ──
        forward_signals_observed=fwd["signals_observed"],
        forward_entries=fwd["entries_total"],
        forward_open=fwd["open_total"],
        forward_closed=fwd["closed_total"],
        forward_wins=fwd["wins_total"],
        forward_win_rate=(round(fwd["wins_total"] / fwd["closed_total"] * 100, 1)
                          if fwd["closed_total"] else None),
        forward_sum_pnl_pct=fwd["sum_pnl_pct"],
        forward_tracks=fwd["tracks"],
        forward_denominator=dict(
            definition="실제로 돌린 전진검증 장부의 신호·체결·청산 (가상 체결, 실주문 아님)",
            time_range=[fwd["first_signal_date"], fwd["last_signal_date"]],
            source_ledger="forward_trades_*.json (track 별 전진검증 장부)",
            tracks=[t.get("track") for t in fwd["tracks"]],
            note="signals = 장부의 signals_detected, closed = n_closed. Shadow 와 합산하지 않는다."),
        forward_last_run_at=fwd.get("last_success"),
        forward_errors=fwd.get("errors"),
        # ── 연구 Shadow (프리레그istered) ──
        research_shadow_registered=sh["registered"],
        research_shadow_signals_prospective=sh["signals_prospective"],
        research_shadow_signals_historical_replay=sh["signals_historical_replay"],
        research_shadow_signals_recorded=sh.get("signals_recorded"),
        research_shadow_signals_late_observation=sh.get("signals_late_observation"),
        research_shadow_signals_catch_up_window=sh.get("signals_catch_up_window"),
        research_shadow_signals_blocked_by_cutoff_gate=sh.get("signals_blocked_by_cutoff_gate"),
        research_shadow_capture_classes=sh.get("capture_classes"),
        research_shadow_prospective_definition=sh.get("prospective_definition"),
        research_shadow_labelled_including_late=sh.get("labelled_including_late"),
        research_shadow_tp_including_late=sh.get("tp_including_late"),
        research_shadow_late_ids=sh.get("late_observation_ids"),
        research_shadow_late_labelled=sh.get("late_labelled"),
        research_shadow_late_tp=sh.get("late_tp"),
        research_shadow_late_fp=sh.get("late_fp"),
        research_shadow_late_net_mean=sh.get("late_net_mean"),
        research_shadow_late_price_gain_mae=sh.get("late_price_gain_mae"),
        research_shadow_late_denominator=sh.get("late_denominator"),
        shadow_labelled=sh["labelled"],
        shadow_tp=sh["tp"],
        shadow_fp=sh["fp"],
        shadow_censored=sh["censored"],
        shadow_pending=sh["pending"],
        shadow_precision=sh["precision"],
        shadow_precision_worst=sh["precision_worst"],
        latency_exact_count=sh["latency_exact_count"],
        latency_assumed_count=sh["latency_assumed_count"],
        shadow_median_staleness_sec=sh["median_staleness_sec"],
        shadow_median_price_gain_err_pct=sh["median_price_gain_err_pct"],
        shadow_status=sh["status"],
        # ── 46차 P0-B: 조회 상태·직전 정상값을 현재값과 **분리**해 싣는다 ──
        shadow_query=sh.get("shadow_query"),
        shadow_last_good=sh.get("shadow_last_good"),
        shadow_metrics_source=sh.get("shadow_metrics_source"),
        shadow_query_status=(sh.get("shadow_query") or {}).get("query_status"),
        shadow_last_good_at=(sh.get("shadow_query") or {}).get("last_good_at"),
        shadow_data_age_sec=(sh.get("shadow_query") or {}).get("data_age_sec"),
        shadow_error_code=(sh.get("shadow_query") or {}).get("error_code"),
        shadow_error_name=(sh.get("shadow_query") or {}).get("error_name"),
        shadow_time_range=sh["time_range"],
        shadow_signal_ids=sh["signal_ids"],
        shadow_prod_ids=sh["prod_ids"],
        shadow_registered_statuses=sh["registered_statuses"],
        shadow_source_ledger=sh["source_ledger"],
        shadow_denominator=sh["denominator"],
        # ── 후보(candidate) 공통 스키마 ──
        raw_lab_candidate_rows=cand["raw_lab_candidate_rows"],
        hypotheses_tested=cand["hypotheses_tested"],
        trials_total=cand["trials_total"] if cand["trials_total"] is not None else trials_total,
        dev_pass=cand["dev_pass"],
        val_pass=cand["val_pass"],
        frozen_candidate_count=cand["frozen_candidate_count"],
        prospective_shadow_registered=cand["prospective_shadow_registered"],
        rejected_count=cand["rejected_count"],
        experiment_sha=cand["experiment_sha"],
        candidate_denominator=cand["denominator"],
        candidate_source_ledger=cand["source_ledger"],
        null_means=cand.get("null_means"), zero_means=cand.get("zero_means"),
        candidate_data_cutoff=cand["data_cutoff"],
        candidate_generation_id=cand["generation_id"],
        # ── 폐기(deprecated) — 이름을 지우지 않고 null + 사유를 남긴다 ──
        candidate_count=None,
        frozen_count=None,
        shadow_signals_measured=None,
        shadow_signals_estimated=None,
        deprecated_keys={
            "shadow_signals_measured": "제31차 P0-1: 전진검증 합계와 혼용돼 있었다 → forward_signals_observed"
                                       " (전진) / research_shadow_signals_prospective (연구 Shadow)로 분리",
            "shadow_signals_estimated": "→ research_shadow_signals_historical_replay",
            "candidate_count": "제31차 P0-2: 원시 후보 행 수였다 → raw_lab_candidate_rows"
                               " / hypotheses_tested / frozen_candidate_count 등으로 분리",
            "frozen_count": "→ frozen_candidate_count",
        },
        status_fields=dict(
            **(dict(r.get("status_fields")) if isinstance(r.get("status_fields"), dict) else {}),
            **{
                "shadow_tp_fp_censored": "measured: prod_signals 의 lab/censored (60분 +5% 도달 기준)",
                "research_shadow": "registered_no_signal = 등록만 되고 아직 신호 0(실제 0)",
            }),
    ))
    return r


def kr_research():
    facts = db_facts("kr")
    fwd = forward_block("kr")
    sh = shadow_block("kr")
    s16 = load(SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json") or {}
    vcp = load(SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_vcp.json") or {}
    s16_ls = s16.get("last_status") or {}
    vcp_ls = vcp.get("last_status") or {}
    lab = load(LAB_STATE["kr"]) or load(LAB["kr"]) or {}
    prov = lab.get("provenance") or {}
    cand = candidates_block("kr", lab)
    d16 = s16_ls.get("as_of")
    vcov = ((vcp_ls.get("net") or {}).get("dates") or {})
    r = dict(
        data_cutoff=facts.get("last_candle"),
        last_complete_session=(d16 or (facts.get("last_candle") or "")[:10] or None),
        candle_count=facts.get("candle_count"),
        candle_count_provenance=_cc_prov(facts),
        universe=facts.get("universe"),
        source_id=facts.get("source_id"),
        collector_errors=facts.get("collector_errors"),
        generation_id=prov.get("experiment_id"),
        research_status=("daily_track_active" if s16_ls.get("as_of") else "not_implemented"),
        last_success=s16.get("last_run_at"),
        last_error_type=((s16_ls.get("errors") or [None])[0]),
        last_error_at=(s16_ls.get("started_at") if (s16_ls.get("errors") or []) else None),
        code_sha=code_sha(RES / "forward_tracker_kr_s16.py", RES / "forward_tracker_kr_vcp.py"),
        daily_tracks=dict(
            KR_S16=dict(as_of=s16_ls.get("as_of"), target_date=s16_ls.get("target_date"),
                        data_gate=s16_ls.get("data_gate"),
                        coverage=s16_ls.get("coverage"), gap_dates=s16_ls.get("gap_dates"),
                        open=len(s16.get("open") or []), pending=len(s16.get("pending") or []),
                        ledger_version=s16.get("ledger_version"),
                        initialization_replay=len(s16.get("initialization_replay") or []),
                        recovery_backfill=len(s16.get("recovery_backfill") or []),
                        prospective=(s16.get("stats") or {}).get("prospective")),
            KR_VCP=dict(as_of=vcp_ls.get("as_of"), coverage=vcov,
                        open=len(vcp.get("open") or []), pending=len(vcp.get("pending") or [])),
        ),
        lab=dict(experiment_id=prov.get("experiment_id"), data_cutoff=prov.get("data_cutoff"),
                 complete=lab.get("complete"), n_candidates=lab.get("n_candidates"),
                 sessions=len((lab.get("meta") or {}).get("days") or [])),
    )
    r.update(timestamp_split("kr", legacy=s16.get("last_run_at"),
                             legacy_meaning="한국 기준: KR_S16 일간 트랙의 마지막 실행(last_run_at)."))
    _apply_split(r, fwd, sh, cand)
    return r


def us_research():
    facts = db_facts("us")
    fwd = forward_block("us")
    sh = shadow_block("us")
    lab = load(LAB["us"]) or {}
    prov = lab.get("provenance") or {}
    cand = candidates_block("us", lab)
    r = dict(
        data_cutoff=facts.get("last_candle"),
        last_complete_session=prov.get("data_cutoff"),
        candle_count=facts.get("candle_count"),
        candle_count_provenance=_cc_prov(facts),
        universe=facts.get("universe"),
        source_id=facts.get("source_id"),
        collector_errors=facts.get("collector_errors"),
        generation_id=prov.get("experiment_id"),
        research_status=("lab_complete" if lab.get("complete") else
                         ("lab_partial" if lab else "not_implemented")),
        last_success=(lab.get("provenance") or {}).get("data_cutoff"),
        last_error_type=None,
        last_error_at=None,
        code_sha=prov.get("code_sha") or code_sha(RES / "strategy_lab.py"),
        lab=dict(experiment_id=prov.get("experiment_id"), data_cutoff=prov.get("data_cutoff"),
                 complete=lab.get("complete"), sessions=prov.get("sessions"),
                 completeness=prov.get("completeness"),
                 cooldown_scope=prov.get("cooldown_scope")),
    )
    r.update(timestamp_split("us", legacy=(lab.get("provenance") or {}).get("data_cutoff"),
                             legacy_meaning="미국 기준: lab 데이터 컷오프 날짜(실행 시각이 아니라 데이터 끝)."))
    _apply_split(r, fwd, sh, cand)
    return r


# ── 30차 P1-E: e2e_connected 와 production_connected 를 **분리**해 싣는다.
def connection_block(mkt):
    """운영 스케줄에서 그 시장의 세대교체·Shadow 단계가 실제로 돈 기록 + 실측 시각·오차."""
    code = MARKET_CODE[mkt]
    out = dict(e2e_connected=True, production_connected=False, rotation=None, prod_stages={},
               shadow_registered=None, signals_prospective=None, expired_stale=None,
               price_gain_error=None, latency=None, execution_net=None,
               measured_at=iso(),
               note=("e2e_connected=29차 격리 e2e 계약 실증(별개) · production_connected=운영 30분 액션에서 "
                     "rotation_runs 행과 prod_runs(Shadow 단계) 호출이 모두 있음"))
    if not UP_LEDGER.exists():
        return out
    c, led = ledger_connect()
    if c is None:
        out["error"] = "ledger_unreadable"
        out["error_detail"] = dict(error_code=led.get("error_code"), error_name=led.get("error_name"),
                                   read_mode=led.get("mode"),
                                   note="원장 조회 실패 — 연결 지표는 null(미측정)이며 '미연결'이 아니다")
        return out
    try:
        tabs = _tables(c)
        if "rotation_runs" in tabs:
            row = c.execute("SELECT status, started_at, finished_at, new_gen, tested, passed"
                            " FROM rotation_runs WHERE market=? ORDER BY started_at DESC LIMIT 1",
                            (code,)).fetchone()
            if row:
                out["rotation"] = dict(status=row[0], started_at=row[1], finished_at=row[2],
                                       generation=row[3], tested=row[4], passed=row[5])
        if "prod_runs" in tabs:
            out["prod_stages"] = dict(c.execute(
                "SELECT stage, COUNT(*) FROM prod_runs WHERE market=? GROUP BY stage", (code,)).fetchall())
        if "prod_shadow" in tabs:
            out["shadow_registered"] = c.execute(
                "SELECT COUNT(*) FROM prod_shadow WHERE market=?", (code,)).fetchone()[0]
        if "prod_signals" in tabs:
            cols = {x[1] for x in c.execute("PRAGMA table_info(prod_signals)")}
            ckey = "capture_class" if "capture_class" in cols else "NULL"
            # 40차 P0-3(긴급): 사전포착(prospective) 성과와 지연·과거 관측 성과를 **분리**해 계산한다.
            #   사전포착이 0건일 때 지연 관측의 MAE·순성과를 성과처럼 보이게 하지 않는다.
            pros_expr = (f"({ckey}='prospective_early_capture')" if ckey != "NULL"
                         else "(status IS NOT NULL AND status!='expired')")
            late_expr = (f"{ckey} IN ('late_observation','catch_up_window')" if ckey != "NULL"
                         else "0")
            r = c.execute("SELECT COUNT(*), SUM(status='expired'), SUM(lab=1), SUM(lab=0),"
                          " AVG(price_gain_err_pct), AVG(event_vs_decision_sec),"
                          " AVG(event_vs_entry_sec), AVG(net_pct), SUM(censored=1),"
                          f" SUM({ckey}='prospective_early_capture'),"
                          f" SUM({ckey}='late_observation'),"
                          f" SUM({ckey}='catch_up_window'),"
                          f" SUM({ckey}='blocked_by_cutoff_gate'),"
                          f" AVG(CASE WHEN {pros_expr} THEN price_gain_err_pct END),"
                          f" AVG(CASE WHEN {pros_expr} THEN net_pct END),"
                          f" SUM(CASE WHEN {pros_expr} AND lab=1 THEN 1 ELSE 0 END),"
                          f" SUM(CASE WHEN {pros_expr} AND lab=0 THEN 1 ELSE 0 END),"
                          f" SUM(CASE WHEN {pros_expr} AND censored=1 THEN 1 ELSE 0 END),"
                          f" AVG(CASE WHEN {late_expr} THEN price_gain_err_pct END),"
                          f" AVG(CASE WHEN {late_expr} THEN net_pct END)"
                          " FROM prod_signals WHERE market=?", (code,)).fetchone()
            out["signals_recorded"] = int(r[0] or 0)
            out["signals_prospective"] = int(r[9] or 0)      # 32차 P0-1: 사전포착 등급만
            out["expired_stale"] = int(r[1] or 0)
            out["late_observation"] = int(r[10] or 0)
            out["catch_up_window"] = int(r[11] or 0)
            out["blocked_by_cutoff_gate"] = int(r[12] or 0)
            out["expired_ratio"] = (round(int(r[1] or 0) / int(r[0]), 4) if r[0] else None)
            # 지연 분포(초) — 늦은 관측의 크기를 P50/P90/P95/Max 로 남긴다.
            st = [int(x[0]) for x in c.execute(
                "SELECT staleness_sec FROM prod_signals WHERE market=? AND staleness_sec IS NOT NULL"
                " ORDER BY staleness_sec", (code,)).fetchall()]
            if st:
                def q(qq):
                    return st[min(len(st) - 1, int(round(qq * (len(st) - 1))))]
                out["staleness_distribution_sec"] = dict(n=len(st), p50=q(0.50), p90=q(0.90),
                                                         p95=q(0.95), max=st[-1],
                                                         min=st[0],
                                                         median=q(0.50))
            stp = [int(x[0]) for x in c.execute(
                f"SELECT staleness_sec FROM prod_signals WHERE market=? AND staleness_sec IS NOT NULL"
                f" AND {ckey}='prospective_early_capture'", (code,)).fetchall()]
            out["prospective_staleness_max_sec"] = max(stp) if stp else None
            if r[0]:
                n_pros = int(r[9] or 0)
                out["price_gain_error"] = (dict(mae_pct=round(r[13], 4), n=n_pros,
                                                definition="|실제 최대 상승폭 − 예상 +5%| — 사전포착(prospective)만")
                                           if r[13] is not None else None)
                out["latency"] = (dict(decision_to_event_sec=round(r[5], 1),
                                       entry_to_event_sec=round(r[6], 1),
                                       definition="사건(+5%) 시각 − 판단/진입 시각. 음수=늦은 관측(전체 신호 기준)")
                                  if r[5] is not None else None)
                out["execution_net"] = (round(r[14], 4) if r[14] is not None else None)
                out["tp"] = int(r[15] or 0)
                out["fp"] = int(r[16] or 0)
                out["censored"] = int(r[17] or 0)
                # 40차: 지연·과거 관측 성과는 **별도 필드**로만 둔다(사전포착 성과로 오해 금지).
                out["late_observation_performance"] = dict(
                    n=int(r[10] or 0) + int(r[11] or 0),
                    mae_pct=(round(r[18], 4) if r[18] is not None else None),
                    net_pct=(round(r[19], 4) if r[19] is not None else None),
                    definition="late_observation + catch_up_window — 사전포착 성과가 아니다")
                out["all_signals_mae_pct"] = round(r[4], 4) if r[4] is not None else None
                out["all_signals_net_pct"] = round(r[7], 4) if r[7] is not None else None
                out["all_signals_note"] = ("전체 신호(늦은 관측 포함) 단순 평균 — 성과 지표로 쓰지 않는다"
                                           if n_pros == 0 else None)
            else:
                # 신호 행 자체가 0건 = **실측된 0**. (조회 실패였다면 위 except 로 빠져 null 이 된다.)
                for _k in ("tp", "fp", "censored"):
                    out[_k] = 0
                out["price_gain_error"] = None
                out["execution_net"] = None
                out["late_observation_performance"] = dict(n=0, mae_pct=None, net_pct=None,
                                                           definition="신호 0건 — 측정된 0")
        out["production_connected"] = bool(out["rotation"] and out["prod_stages"])
    except sqlite3.Error as exc:
        out["error"] = type(exc).__name__
        # 41차 P1-A: 연결 블록 조회 실패도 같은 진단(코드·권한·경합·환경)을 남긴다.
        try:
            out["error_detail"] = SD.diagnose(exc, db_path=UP_LEDGER, phase="monitor.connection_block",
                                              table="prod_signals")
        except Exception:
            out["error_detail"] = dict(exc_type=type(exc).__name__, message=str(exc)[:200])
    out["read_mode"] = led.get("mode")
    return out


def stale_gate_block():
    try:
        d = json.loads((RES / "stale_gate_freeze_20261120.json").read_text(encoding="utf-8"))
        return dict(values=d.get("values"), hash=d.get("hash"), scope=d.get("scope"),
                    basis=d.get("basis"), frozen_at=d.get("frozen_at"),
                    change_rule=d.get("change_rule"))
    except Exception:
        return None


def consistency(doc):
    """3시장 합계·교차 검증 — 문서 안의 숫자가 서로 맞는지 스스로 확인한다."""
    mk = doc.get("markets") or {}
    mm = {k: v for k, v in mk.items() if isinstance(v, dict)}
    fwd = {k: m.get("forward_signals_observed") for k, m in mm.items()}
    closed = {k: m.get("forward_closed") for k, m in mm.items()}
    shp = {k: m.get("research_shadow_signals_prospective") for k, m in mm.items()}
    track_sig = {}
    for k, m in mk.items():
        if not isinstance(m, dict):
            continue
        track_sig[k] = sum(int((t or {}).get("signals") or 0)
                           for t in (m.get("forward_tracks") or []) if isinstance(t, dict))
    closed_tracks = {}
    for k, m in mk.items():
        if not isinstance(m, dict):
            continue
        closed_tracks[k] = sum(int((t or {}).get("closed") or 0)
                               for t in (m.get("forward_tracks") or []) if isinstance(t, dict))
    checks = {
        "forward_signals_sum": sum(v or 0 for v in fwd.values()),
        "forward_closed_sum": sum(v or 0 for v in closed.values()),
        "tracks_closed_by_market": closed_tracks,
        "tracks_closed_sum": sum(closed_tracks.values()),
        "forward_closed_equals_tracks": all((closed.get(k) or 0) == (closed_tracks.get(k) or 0) for k in mk),
        "research_shadow_prospective_sum": (None if any(v is None for v in shp.values())
                                              else int(sum(shp.values() or 0))),
        "shadow_query_error_markets": [k for k, m in mm.items()
                                       if str(m.get("shadow_status") or "").startswith("query_error")],
        # 46차 P0-B: 실패를 정상/0 으로 세지 않는다 — 실패 시장은 합계에서 제외하고 따로 보고한다.
        "shadow_measured_markets": [k for k, m in mm.items()
                                    if m.get("shadow_query_status") in
                                    ("ok", "ok_after_retry", "snapshot", "stale_snapshot")],
        "shadow_stale_snapshot_markets": [k for k, m in mm.items()
                                          if m.get("shadow_query_status") == "stale_snapshot"],
        "ledger_read_ok": (doc.get("ledger_read") or {}).get("ok"),
        "ledger_read_status": (doc.get("ledger_read") or {}).get("query_status"),
        "forward_by_market": fwd,
        "forward_closed_by_market": closed,
        "shadow_prospective_by_market": shp,
        "tracks_signals_by_market": track_sig,
        "forward_equals_tracks": all((fwd.get(k) or 0) == (track_sig.get(k) or 0) for k in mk),
        "shadow_separate_from_forward": all(
            (shp.get(k) or 0) != (fwd.get(k) or 0) for k in mk),
        "deprecated_null": all((m.get("shadow_signals_measured") is None
                                and m.get("candidate_count") is None) for m in mk.values()
                               if isinstance(m, dict)),
        "schema_version": SCHEMA_VERSION,
        "protocol_version": protocol()["version"],
    }
    return checks


def enrich(doc: dict) -> dict:
    """소비자별 별칭(updated_at·generation·status·last_error) — 값은 같은 것을 다른 이름으로도 싣는다."""
    for key, m in (doc.get("markets") or {}).items():
        if not isinstance(m, dict):
            continue
        m.setdefault("updated_at", doc.get("generated_at"))
        m.setdefault("generation", m.get("generation_id"))
        m.setdefault("status", m.get("research_status"))
        m.setdefault("last_error", m.get("last_error_type"))
        # 별칭도 새 의미로 맞춘다(전에는 estimated 였다 — 잘못된 이름이었다).
        m.setdefault("shadow_signals_historical", m.get("research_shadow_signals_historical_replay"))
    return doc


def cache_path():
    """research 문서 캐시 위치 — 예약 샌드박스에서는 DASH_STATE_DIR(자기 state/)만 쓰기 가능."""
    import os
    d = os.environ.get("DASH_STATE_DIR")
    return (Path(d) / "monitor_research_20261120.json") if d else (RES / "monitor_research_20261120.json")


def load_cached():
    for p in (cache_path(), RES / "monitor_research_20261120.json"):
        try:
            d = json.loads(Path(p).read_text(encoding="utf-8"))
            if isinstance(d, dict) and len((d.get("markets") or {})) == 3:
                return d
        except Exception:
            continue
    return None


def cache_age_s() -> float | None:
    try:
        return time.time() - cache_path().stat().st_mtime
    except OSError:
        try:
            return time.time() - (RES / "monitor_research_20261120.json").stat().st_mtime
        except OSError:
            return None


def _cache_state(doc: dict) -> dict:
    """46차 P0-B: 캐시가 **무엇을 담고 있는지** 따로 적는다(fresh / snapshot / last_good / unavailable)."""
    mm = doc.get("markets") or {}
    return {
        "written_at": doc.get("generated_at"),
        "ledger_read_ok": (doc.get("ledger_read") or {}).get("ok"),
        "ledger_read_status": (doc.get("ledger_read") or {}).get("query_status"),
        "ledger_data_age_sec": (doc.get("ledger_read") or {}).get("data_age_sec"),
        "shadow_metrics_by_market": {k: (m.get("shadow_metrics_source") if isinstance(m, dict) else None)
                                     for k, m in mm.items()},
        "shadow_query_status_by_market": {k: (m.get("shadow_query_status") if isinstance(m, dict) else None)
                                          for k, m in mm.items()},
        "note": ("shadow_metrics_source: live=살아있는 원장 직접(mode=ro) · snapshot=일관 사본(나이는 "
                 "ledger_read.data_age_sec=원장 mtime 기준) · "
                 "unavailable=조회 실패(현재값 null, shadow_last_good 에 직전 정상값·나이). "
                 "이 블록이 '지금 값'과 '직전 정상값'을 구분하는 유일한 신호다."),
    }


def build_and_save() -> dict:
    doc = enrich(build())
    doc["cache_state"] = _cache_state(doc)
    doc["cache_health"] = cache_health()
    out = cache_path()
    try:
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_suffix(".tmp")
        tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, out)
        doc["_saved_to"] = str(out.name)
    except Exception as exc:
        doc["_save_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
    # 연구/ 폴더도 갱신 가능하면 함께 남긴다(로컬/AI 턴용).
    try:
        alt = RES / "monitor_research_20261120.json"
        if alt != out:
            alt.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    except Exception:
        pass
    # 94차 #20171 3항: 파일을 쓴 **뒤** 캐시 나이를 다시 재어 파일 안의 블록을 맞춘다.
    #   (쓰기 전에 재면 한 회차 뒤처진 나이·last_ok 가 게시된다)
    doc["cache_health"] = _patch_cache_health(out)
    return doc


def _patch_cache_health(path=None) -> dict:
    """캐시 파일 안의 `cache_health` 블록만 지금 시각으로 다시 써 넣는다(원자적)."""
    p = Path(path) if path else cache_path()
    h = cache_health()
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(d, dict):
            d["cache_health"] = h
            tmp = p.with_suffix(".tmp")
            tmp.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")
            os.replace(tmp, p)
    except Exception:
        pass
    return h


def refresh_if_stale(max_age_s: float = 420.0) -> dict:
    """캐시가 신선하면 그대로, 아니면 다시 만든다. 실패하면 마지막 캐시로 폴백한다.

    94차 #20171 3항: 시작에 `attempt` 를, 끝에 `ok` 를 남긴다. 실패(예외·timeout)하면
    `last_error`·`last_failed_at` 이 상태 파일에 남고, 게시 블록(`cache_health`)이
    직전 정상값의 나이(`stale_age_sec`)와 함께 보여준다.
    """
    age = cache_age_s()
    if age is not None and age < max_age_s:
        cached = load_cached()
        if cached:
            cached["_cache_age_s"] = round(age, 1)
            cached["cache_health"] = cache_health()
            return enrich(cached)
    mark_refresh_attempt("refresh")
    try:
        doc = build_and_save()
        mark_refresh_ok(doc, "refresh")
        doc["cache_health"] = cache_health()        # 방금 성공을 반영해 다시 싣는다
        return doc
    except BaseException as exc:            # noqa: BLE001 — 실패 사유를 먼저 남기고 폴백
        try:
            mark_refresh_fail(exc, "refresh")
        except Exception:
            pass
        cached = load_cached()
        if cached:
            cached["_rebuild_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
            cached["cache_health"] = cache_health()
            return enrich(cached)
        raise


def build():
    doc = {
        "generated_at": iso(),
        "schema": SCHEMA_VERSION,
        "protocol_version": protocol()["version"],
        "protocol_hash": protocol()["hash"],
        "note": ("시장별 연구 상태(Ⅴ.2) — 전진검증과 연구 Shadow 를 분리한 schema 3. "
                 "null 은 미측정·미구현이며 status_fields 에 사유가 있다. 0 은 실제 0. "
                 "절대경로·비밀·개인정보 없음."),
        "markets": {"upbit": up_research(), "kr": kr_research(), "us": us_research()},
    }
    for _k in ("upbit", "kr", "us"):
        try:
            doc["markets"][_k]["connection"] = connection_block(_k)
        except Exception as exc:
            doc["markets"][_k]["connection"] = {"error": type(exc).__name__}
    doc["stale_gate"] = stale_gate_block()
    doc["ledger_read"] = ledger_read_block()          # 46차 P0-B: 원장 읽기 상태(공유 파일 1개)
    doc["consistency"] = consistency(doc)
    return doc


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="monitor/latest.json research 3시장 문서 생성/캐시")
    ap.add_argument("--refresh", action="store_true",
                    help="캐시가 오래됐을 때만 다시 만든다(5분 푸시 경로용)")
    ap.add_argument("--max-age", type=float, default=420.0)
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--verify-counts", action="store_true",
                    help="세 시장 COUNT(*) 와 MAX(rowid) 를 실제로 재어 state 에 남긴다"
                         "(오프라인 전용 — 5분 회차 예산 밖에서 돌린다)")
    a = ap.parse_args()
    if a.verify_counts:
        verify_counts(invoked_by="cli:--verify-counts")
        raise SystemExit(0)
    if a.refresh:
        doc = refresh_if_stale(a.max_age)
    else:
        mark_refresh_attempt("rebuild")
        doc = build_and_save()
        mark_refresh_ok(doc, "rebuild")
    if not a.quiet:
        print(json.dumps(doc, ensure_ascii=False, indent=1)[:3000])
    print("saved", cache_path())
