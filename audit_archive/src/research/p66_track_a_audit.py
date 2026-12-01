#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p66_track_a_audit.py — 제66차 트랙A: UP·KR·US 3시장 데이터 무결성·운영 상태 전수 감사.

원칙
  · 모든 운영 산출물은 **읽기 전용**(`mode=ro` / safe_ro 스냅숏)으로만 읽는다. 원본 DB·상태파일·
    check.sh·수집기 코드는 한 바이트도 쓰지 않는다. 쓰기는 `research/.p66_track_a/` 안에만 한다.
  · 3시장을 섞지 않고 UP / KR / US 로 각각 분리 기록한다.
  · 수집 상태(1·2단계)와 전략 실행 7단계(수집→저장→특징→후보→진입→청산→보고)를 분리한다.
  · 8개 운영 상태(정상·지연·중단·락경합·시드실패·무신호·부분수집·복구대기)를 분리해 판정한다.

출력: research/evaluation_summaries/gpt_66th_track_a_20261123.json 의 "audit" 절(다른 절은 보존).
"""
from __future__ import annotations

import json
import re
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import safe_ro  # noqa: E402

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
OUT_JSON = RESEARCH / "evaluation_summaries" / "gpt_66th_track_a_20261123.json"
WORK = RESEARCH / ".p66_track_a" / "audit"
KST = timezone(timedelta(hours=9))
NOW = datetime.now(KST)

ACTIONS = {
    "up_collect": "📈-업비트-모의투자-분석",
    "up_forward": "📊-업비트-전진검증-채점",
    "kr": "🇰🇷-한국주식-패턴-분석",
    "us": "🇺🇸-미국주식-패턴-분석",
    "selfdev": "🔬-자가발전-패턴-연구",
    "up_shadow": "🔬-up-shadow-수신정렬-연구",
    "p1p2": "🔬-p1-p2-독립-shadow-전진",
    "kr_daily": "🇰🇷-한국장-일간-재탐색",
    "guard": "🛡️-파이프라인-정지-감시",
}

DB_FILES = {
    "UP": ("up_collect", "state/upbit_1m.db", "market", True),
    "KR": ("kr", "state/kr_1m.db", "symbol", False),
    "US": ("us", "state/us_1m.db", "symbol", False),
}


def addir(action: str) -> Path:
    return WS / "scheduled-actions" / action


def jload(p: Path, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def action_meta(action: str) -> dict:
    d = jload(addir(action) / "meta.json", {}) or {}
    return {
        "next_run_at": d.get("next_run_at"),
        "last_started_run_at": d.get("last_started_run_at"),
        "last_finished_run_at": d.get("last_finished_run_at"),
        "check_fail_count": d.get("check_fail_count"),
        "check_failure_generation": d.get("check_failure_generation"),
        "last_failed_check_run_at": d.get("last_failed_check_run_at"),
        "registered": bool(d.get("registered_at")),
    }


HB_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) KST\t(.*)$")


def heartbeat(action: str) -> dict:
    """check_heartbeat.log 마지막 줄 + 최근 24h 최대 공백 + 구간 목록(최근 7일)."""
    p = addir(action) / "state" / "check_heartbeat.log"
    rows, gaps = [], []
    try:
        lines = p.read_text(encoding="utf-8", errors="replace").strip().split("\n")
    except Exception:
        return {"exists": False}
    for line in lines:
        m = HB_RE.match(line)
        if not m:
            continue
        try:
            ts = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
        except Exception:
            continue
        rows.append((ts, m.group(2)))
    for (a, _), (b, _) in zip(rows, rows[1:]):
        mins = (b - a).total_seconds() / 60.0
        if mins > 12:
            gaps.append({"from": a.isoformat(), "to": b.isoformat(),
                         "minutes": round(mins, 1)})
    last24 = [g for g in gaps if (NOW - datetime.fromisoformat(g["to"])).total_seconds() < 86400]
    last = rows[-1] if rows else None
    return {
        "exists": True,
        "lines": len(rows),
        "last_at": last[0].isoformat() if last else None,
        "last_state": last[1] if last else None,
        "last_age_min": round((NOW - last[0]).total_seconds() / 60.0, 1) if last else None,
        "gaps_gt_12min_7d": gaps[-10:],
        "max_gap_24h_min": max([g["minutes"] for g in last24], default=0.0),
    }


def db_facts(market: str) -> dict:
    action, rel, symcol, ts_text = DB_FILES[market]
    path = addir(ACTIONS[action]) / rel
    out = {"path": str(path.relative_to(WS)), "exists": path.exists()}
    if not path.exists():
        return out
    out["bytes"] = path.stat().st_size
    out["mtime"] = datetime.fromtimestamp(path.stat().st_mtime, KST).isoformat()
    snapdir = WORK / "snapshots"
    try:
        conn, info = safe_ro.open_ro(path, timeout=3.0, snap_dir=snapdir,
                                     health_path=WORK / "db_read_health_audit.json",
                                     label=path.stem)
    except Exception as exc:
        out["open_error"] = "%s: %s" % (type(exc).__name__, exc)
        return out
    out["open_mode"] = info.get("mode")
    out["open_retries"] = info.get("retries")
    out["open_replica_reject"] = info.get("replica_reject")
    out["open_last_error"] = info.get("last_error")
    try:
        t0 = time.monotonic()
        out["rows"] = conn.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        out["count_seconds"] = round(time.monotonic() - t0, 2)
        out["symbols_with_candles"] = conn.execute(
            "SELECT COUNT(DISTINCT %s) FROM candles_1m" % symcol).fetchone()[0]
        ts_expr = "substr(ts_kst,1,16)" if market == "UP" else "ts_utc"
        mn, mx = conn.execute("SELECT MIN(%s), MAX(%s) FROM candles_1m" % (ts_expr, ts_expr)).fetchone()
        out["first_bar"] = mn
        out["last_bar"] = mx
        if market == "UP":
            last_dt = datetime.strptime(mx, "%Y-%m-%dT%H:%M").replace(tzinfo=KST)
        elif isinstance(mx, (int, float)):
            last_dt = datetime.fromtimestamp(int(mx), KST)
        else:
            last_dt = datetime.strptime(str(mx)[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
        out["last_bar_age_min"] = round((NOW - last_dt).total_seconds() / 60.0, 1)
        out["last_bar_kst"] = last_dt.strftime("%Y-%m-%d %H:%M KST")
        out["first_bar_kst"] = (str(mn) if market == "UP"
                                else datetime.fromtimestamp(int(mn), KST).strftime("%Y-%m-%d %H:%M KST")
                                if isinstance(mn, (int, float)) else str(mn))
        try:
            out["fetch_log_rows"] = conn.execute("SELECT COUNT(*) FROM fetch_log").fetchone()[0]
            out["fetch_log_ok"] = conn.execute(
                "SELECT COUNT(*) FROM fetch_log WHERE status='ok'").fetchone()[0]
            out["fetch_log_candles_saved"] = conn.execute(
                "SELECT COALESCE(SUM(candles_saved),0) FROM fetch_log").fetchone()[0]
            out["fetch_log_last_fetched"] = conn.execute(
                "SELECT MAX(last_fetched_at) FROM fetch_log").fetchone()[0]
            if out["rows"]:
                delta = out["rows"] - out["fetch_log_candles_saved"]
                out["candles_delta_vs_fetch_log"] = delta
                out["candles_delta_pct"] = round(delta / out["rows"] * 100.0, 2)
        except sqlite3.Error as exc:
            out["fetch_log_error"] = str(exc)[:160]
        # 최근 6시간 분당 봉 수(수집 공백 실측) — UP 만(24h 시장), KR/US 는 장외 공백이 정상이라 생략
        if market == "UP":
            since = (NOW - timedelta(hours=6)).strftime("%Y-%m-%dT%H:%M")
            rows = conn.execute(
                "SELECT substr(ts_kst,1,16) m, COUNT(*) FROM candles_1m"
                " WHERE ts_kst >= ? GROUP BY m ORDER BY m", (since,)).fetchall()
            counts = {r[0]: r[1] for r in rows}
            minutes = [(NOW - timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M")
                       for i in range(0, 360)]
            empty = [m for m in minutes if counts.get(m, 0) == 0]
            bounds = (NOW - timedelta(hours=6), NOW - timedelta(minutes=1))
            empty_in = [m for m in empty
                        if bounds[0] <= datetime.strptime(m, "%Y-%m-%dT%H:%M").replace(tzinfo=KST) <= bounds[1]]
            out["last6h_minutes_with_bars"] = len(counts)
            out["last6h_empty_minutes"] = len(empty_in)
            out["last6h_empty_sample"] = sorted(empty_in)[:12]
            out["last6h_min_bar_symbols"] = min(counts.values()) if counts else 0
            out["last6h_median_bar_symbols"] = (
                sorted(counts.values())[len(counts) // 2] if counts else 0)
    except sqlite3.Error as exc:
        out["query_error"] = str(exc)[:200]
    finally:
        try:
            conn.close()
        except Exception:
            pass
    return out


def session_expectation(market: str, now: datetime) -> dict:
    """지금 이 시장에 새 봉이 나와야 하는가(휴장/장외 판정)."""
    if market == "UP":
        return {"open": True, "reason": "24시간 시장", "max_age_min": 10}
    if market == "KR":
        if now.weekday() >= 5:
            return {"open": False, "reason": "주말(휴장)", "max_age_min": None}
        mins = now.hour * 60 + now.minute
        if 9 * 60 <= mins <= 15 * 60 + 30:
            return {"open": True, "reason": "한국 정규장", "max_age_min": 12}
        return {"open": False, "reason": "한국장 외 시간", "max_age_min": None}
    # US: ET 정규장 09:30~16:00
    et = now.astimezone(timezone(timedelta(hours=-5)))  # 2026-11 기준 EST
    if et.weekday() >= 5:
        return {"open": False, "reason": "미국 주말(휴장)", "max_age_min": None}
    mins = et.hour * 60 + et.minute
    if 9 * 60 + 30 <= mins <= 16 * 60:
        return {"open": True, "reason": "미국 정규장(ET)", "max_age_min": 12}
    return {"open": False, "reason": "미국 정규장 외(프리/애프터)", "max_age_min": None}


def track_facts(market: str) -> dict:
    """시장별 전진검증 트랙 장부(특징→후보→진입→청산 단계의 실측 근거)."""
    if market == "UP":
        files = {"UPBIT_GEN3": (addir(ACTIONS["up_forward"]), "state/forward_trades_gen3.json"),
                 "UP_ZVOL_GATE": (addir(ACTIONS["up_forward"]), "state/forward_trades_zvol.json"),
                 "UPBIT_GEN2": (addir(ACTIONS["up_forward"]), "state/forward_trades_gen2.json")}
    elif market == "KR":
        files = {"KR_S16": (addir(ACTIONS["kr"]), "state/forward_trades_kr_s16.json"),
                 "KR_VCP": (addir(ACTIONS["kr"]), "state/forward_trades_kr_vcp.json")}
    else:
        files = {"US_GEN16": (addir(ACTIONS["us"]), "state/forward_trades_gen16.json"),
                 "US_WAVE_RANK": (addir(ACTIONS["us"]), "state/forward_trades_wave.json")}
    out = {}
    for name, (base, rel) in files.items():
        d = jload(base / rel)
        if not d:
            out[name] = {"state_file": rel, "readable": False}
            continue
        st = d.get("stats") or {}
        ls = d.get("last_scan") or {}
        status = d.get("last_status") or {}
        out[name] = {
            "state_file": rel,
            "readable": True,
            "last_run_at": d.get("last_run_at"),
            "run_count": d.get("run_count"),
            "signals_detected": st.get("signals_detected"),
            "entries": st.get("entries"),
            "no_fill": st.get("no_fill"),
            "n_closed": st.get("n_closed"),
            "wins": st.get("wins"),
            "losses": st.get("losses"),
            "sum_pnl_pct": st.get("sum_pnl_pct"),
            "avg_pnl_pct": (round(st["sum_pnl_pct"] / st["n_closed"], 4)
                            if st.get("n_closed") else None),
            "pending": len(d.get("pending") or []),
            "open": len(d.get("open") or []),
            "closed_rows": len(d.get("closed") or []),
            "last_scan": {k: ls.get(k) for k in
                          ("universe", "scanned", "truncated", "hot", "hot_signals",
                           "new_signals", "filled", "closed", "runtime_ms", "day_seed",
                           "session")},
            "status_ok": status.get("ok"),
            "runtime_ms": status.get("runtime_ms"),
            "budget_exceeded": status.get("budget_exceeded"),
            "ledger_warn": (status.get("ledger") or {}).get("warn"),
            "ledger_last_error": (status.get("ledger") or {}).get("last_error"),
        }
    return out


def selfdev_facts() -> dict:
    """자가발전 엔진(3시장 공통) — rotation 상태·오류·prod 단계 정지 여부."""
    p = addir(ACTIONS["selfdev"]) / "state" / "knowledge.db"
    out = {"db": str(p.relative_to(WS)), "exists": p.exists()}
    if not p.exists():
        return out
    try:
        c = sqlite3.connect("file:%s?mode=ro" % p, uri=True)
        out["rotation_status_counts"] = dict(c.execute(
            "SELECT status, COUNT(*) FROM rotation_runs GROUP BY status ORDER BY 2 DESC").fetchall())
        out["rotation_total"] = c.execute("SELECT COUNT(*) FROM rotation_runs").fetchone()[0]
        day_ago = (NOW - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
        out["rotation_24h"] = {k: v for k, v in c.execute(
            "SELECT status, COUNT(*) FROM rotation_runs WHERE started_at >= ?"
            " GROUP BY status", (day_ago,)).fetchall()}
        out["rotation_errors_total"] = c.execute("SELECT COUNT(*) FROM rotation_errors").fetchone()[0]
        out["rotation_errors_24h"] = c.execute(
            "SELECT COUNT(*) FROM rotation_errors WHERE created_at >= ?", (day_ago,)).fetchone()[0]
        out["rotation_error_messages"] = [
            {"at": r[0], "type": r[1], "msg": r[2]} for r in c.execute(
                "SELECT created_at, exc_type, exc_message FROM rotation_errors"
                " ORDER BY created_at DESC LIMIT 5")]
        out["interrupted_recent"] = [
            {"rotation_id": r[0], "market": r[1], "started": r[2], "finished": r[3]}
            for r in c.execute(
                "SELECT rotation_id, market, started_at, finished_at FROM rotation_runs"
                " WHERE status='interrupted' ORDER BY started_at DESC LIMIT 5")]
        prod = {r[0]: {"last_scan_at": r[1], "next_stage": None} for r in c.execute(
            "SELECT market, value, updated_at FROM prod_state WHERE key='last_scan_at'")}
        for r in c.execute("SELECT market, key, value FROM prod_state WHERE key='next_stage'"):
            if r[0] in prod:
                prod[r[0]]["next_stage"] = r[2]
        for m, v in prod.items():
            if v["last_scan_at"]:
                try:
                    dt = datetime.strptime(v["last_scan_at"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST)
                    v["age_hours"] = round((NOW - dt).total_seconds() / 3600.0, 1)
                except Exception:
                    v["age_hours"] = None
        out["prod"] = prod
        out["steps_status"] = dict(c.execute(
            "SELECT status, COUNT(*) FROM rotation_steps GROUP BY status").fetchall())
        c.close()
    except sqlite3.Error as exc:
        out["error"] = "%s: %s" % (type(exc).__name__, exc)
    return out


def shadow_facts() -> dict:
    out = {}
    # 🔬 up-shadow 수신정렬 연구
    base = addir(ACTIONS["up_shadow"]) / "state"
    last = jload(base / "last_run.json", {}) or {}
    runs = []
    try:
        for line in (base / "runs.jsonl").read_text(encoding="utf-8",
                                                    errors="replace").strip().split("\n")[-1:]:
            if line.strip():
                runs.append(json.loads(line))
    except Exception:
        pass
    out["up_shadow"] = {
        "last_run_keys": sorted(last.keys())[:12],
        "last_run_at": last.get("at") or last.get("run_at"),
        "runs_jsonl_tail": runs[0] if runs else None,
        "signals_lines": _count_lines(base / "live_signals.jsonl"),
        "v16_signal_lines": _count_lines(base / "v16_signals.jsonl"),
    }
    # 🔬 p1·p2 독립 shadow
    base2 = addir(ACTIONS["p1p2"]) / "state"
    lt = jload(base2 / "last_tick.json", {}) or {}
    ticks = []
    try:
        lines = (base2 / "ticks.jsonl").read_text(encoding="utf-8",
                                                  errors="replace").strip().split("\n")
        for line in lines[-3:]:
            if line.strip():
                ticks.append(json.loads(line))
    except Exception:
        pass
    out["p1p2"] = {
        "last_tick_id": lt.get("tick_id"),
        "counts": lt.get("counts"),
        "elapsed_ms": lt.get("elapsed_ms"),
        "frozen_code_matches": lt.get("frozen_code_matches"),
        "ticks_total": _count_lines(base2 / "ticks.jsonl"),
        "ticks_tail": ticks,
        "runner_err_bytes": (base2 / "runner.log").stat().st_size if (base2 / "runner.log").exists() else 0,
    }
    out["p1p2"]["runner_cantopen_lines"] = _count_occ(base2 / "runner.log",
                                                      "unable to open database file")
    return out


def _count_lines(p: Path) -> int:
    try:
        return sum(1 for line in p.read_text(encoding="utf-8", errors="replace").split("\n")
                   if line.strip())
    except Exception:
        return 0


def _count_occ(p: Path, needle: str) -> int:
    try:
        return p.read_text(encoding="utf-8", errors="replace").count(needle)
    except Exception:
        return 0


def gap_overlaps_session(market: str, gap: dict) -> bool:
    """그 공백 구간이 그 시장의 거래시간과 겹쳤는가(장외 공백은 데이터 영향이 없다)."""
    try:
        a = datetime.fromisoformat(gap["from"])
        b = datetime.fromisoformat(gap["to"])
    except Exception:
        return True
    step = timedelta(minutes=5)
    t = a
    while t <= b:
        if session_expectation(market, t)["open"]:
            return True
        t += step
    # 짧은 공백은 위 표본이 놓칠 수 있으므로 구간 중앙도 본다
    return session_expectation(market, a + (b - a) / 2)["open"]


def classify(market: str, db: dict, sess: dict, tracks: dict, hb: dict, meta: dict) -> dict:
    """8개 운영 상태를 분리 판정한다(동시에 여러 개가 참일 수 있으므로 플래그 목록으로 남긴다)."""
    flags = []
    ev = {}

    # ① 정상
    normal = True
    # ② 지연
    delayed = False
    if sess["open"] and db.get("last_bar_age_min") is not None:
        if db["last_bar_age_min"] > sess["max_age_min"]:
            delayed = True
            normal = False
            ev["지연"] = "마지막 봉 %s분 전(장중 허용 %s분)" % (
                db["last_bar_age_min"], sess["max_age_min"])
    # ③ 중단(스케줄 공백) — 그 시장의 거래시간과 겹친 공백만 데이터 영향이 있다
    stopped = False
    data_gaps = [g for g in (hb.get("gaps_gt_12min_7d") or [])
                 if gap_overlaps_session(market, g)
                 and (NOW - datetime.fromisoformat(g["to"])).total_seconds() < 86400]
    if data_gaps:
        stopped = True
        normal = False
        g = max(data_gaps, key=lambda x: x["minutes"])
        ev["중단"] = "거래시간과 겹친 공백 %s → %s (%.1f분)" % (g["from"], g["to"], g["minutes"])
    if hb.get("max_gap_24h_min", 0) > 15 and market == "UP":
        stopped = True
        normal = False
        ev.setdefault("중단", "24시간 내 최대 공백 %.1f분" % hb["max_gap_24h_min"])
    if hb.get("last_age_min") is not None and hb["last_age_min"] > 15:
        stopped = True
        normal = False
        ev["중단_now"] = "하트비트가 %.1f분째 없음" % hb["last_age_min"]
    # ④ 락경합(없음/있음은 selfdev 쪽에서 채운다)
    lock = False
    # ⑤ 시드실패
    seed_fail = False
    for name, t in tracks.items():
        ds = (t.get("last_scan") or {}).get("day_seed")
        if isinstance(ds, dict) and ds.get("ok") is False:
            seed_fail = True
            ev["시드실패"] = "%s day_seed.ok=false" % name
    # ⑥ 무신호 / 거짓 무신호
    no_signal = False
    false_no_signal = False
    for name, t in tracks.items():
        ls = t.get("last_scan") or {}
        scanned = ls.get("scanned")
        newsig = ls.get("new_signals")
        sess_gate = ls.get("session")
        if isinstance(sess_gate, dict) and sess_gate.get("ok") is False:
            continue          # 정규장 전용 트랙이 장외라 스캔하지 않은 것은 정상(거짓 무신호 아님)
        if scanned is not None and newsig == 0:
            if scanned == 0:
                false_no_signal = True
                ev.setdefault("거짓무신호", []).append("%s scanned=0" % name)
            else:
                no_signal = True
    # replica 지연으로 인한 거짓 무신호(마지막 봉이 창보다 오래됨)
    if db.get("open_replica_reject"):
        ev["replica_reject"] = db["open_replica_reject"]
    # ⑦ 부분수집
    partial = False
    if db.get("fetch_log_rows") and db.get("symbols_with_candles"):
        pass
    for name, t in tracks.items():
        ls = t.get("last_scan") or {}
        u, s = ls.get("universe"), ls.get("scanned")
        if u and s is not None and s < u * 0.9:
            partial = True
            ev.setdefault("부분수집", []).append("%s scanned %s/%s" % (name, s, u))
    if db.get("last6h_empty_minutes"):
        ev["빈분"] = "%s분(최근 6시간)" % db["last6h_empty_minutes"]
    # ⑧ 복구대기(중단 직후: 마지막 봉이 최근이 아니지만 장이 열려 있고 공백이 곧 메워질 수 있음)
    recovery = bool(stopped and sess["open"] and (db.get("last_bar_age_min") or 0) > 10)

    flags = []
    for name, cond in (("정상", normal and not any([delayed, stopped, lock, seed_fail,
                                                   false_no_signal, partial])),
                       ("지연", delayed), ("중단", stopped), ("락경합", lock),
                       ("시드실패", seed_fail), ("무신호", no_signal),
                       ("부분수집", partial), ("복구대기", recovery)):
        if cond:
            flags.append(name)
    return {"states": flags or ["정상"], "evidence": ev}


def seven_stage(market: str, db: dict, sess: dict, tracks: dict, hb: dict,
                meta: dict, extra: dict) -> dict:
    """수집 → 저장 → 특징 → 후보 → 진입 → 청산 → 보고 (각 단계 OK/WARN/FAIL/NA)."""
    s = {}
    # 1 수집
    ok = (not hb.get("max_gap_24h_min", 0) > 15) and not sess["open"] or (
        sess["open"] and (db.get("last_bar_age_min") or 999) <= sess["max_age_min"])
    if sess["open"]:
        st = "OK" if (db.get("last_bar_age_min") or 9999) <= sess["max_age_min"] else "WARN"
        if hb.get("max_gap_24h_min", 0) > 15:
            st = "WARN"
    else:
        st = "NA"
    s["1_수집"] = {"status": st, "last_bar_age_min": db.get("last_bar_age_min"),
                   "session": sess, "heartbeat_max_gap_24h_min": hb.get("max_gap_24h_min"),
                   "collector": extra.get("collector")}
    # 2 저장
    pct = db.get("candles_delta_pct")
    st = "NA" if db.get("rows") is None else ("WARN" if pct is not None and abs(pct) > 5 else "OK")
    s["2_저장"] = {"status": st, "rows": db.get("rows"),
                   "symbols": db.get("symbols_with_candles"),
                   "fetch_log_rows": db.get("fetch_log_rows"),
                   "candles_delta_vs_fetch_log": db.get("candles_delta_vs_fetch_log"),
                   "candles_delta_pct": pct,
                   "read_mode": db.get("open_mode")}
    # 3 특징 / 4 후보 / 5 진입 / 6 청산
    feat, cand, entry, exit_ = [], [], [], []
    for name, t in tracks.items():
        ls = t.get("last_scan") or {}
        feat.append({"track": name, "runtime_ms": t.get("runtime_ms"),
                     "budget_exceeded": t.get("budget_exceeded"),
                     "scanned": ls.get("scanned"), "universe": ls.get("universe")})
        cand.append({"track": name, "new_signals": ls.get("new_signals"),
                     "signals_total": t.get("signals_detected")})
        entry.append({"track": name, "entries": t.get("entries"),
                      "no_fill": t.get("no_fill"), "pending": t.get("pending"),
                      "signals_total": t.get("signals_detected")})
        exit_.append({"track": name, "closed": t.get("n_closed"),
                      "wins": t.get("wins"), "losses": t.get("losses"),
                      "avg_pnl_pct": t.get("avg_pnl_pct"),
                      "sum_pnl_pct": t.get("sum_pnl_pct")})
    any_budget = any(f.get("budget_exceeded") for f in feat)
    s["3_특징"] = {"status": "WARN" if any_budget else "OK", "tracks": feat}
    s["4_후보"] = {"status": "OK", "tracks": cand}
    # 진입: 신호는 있는데 체결이 0이면 WARN(단, 장 마감·대기 구조면 NA/WARN 구분)
    ent_ok = []
    for e in entry:
        if e["entries"] and e["entries"] > 0:
            ent_ok.append("OK")
        elif e["signals_total"] and e["pending"]:
            ent_ok.append("NA(대기)")
        elif e["signals_total"]:
            ent_ok.append("WARN(체결0)")
        else:
            ent_ok.append("NA(신호없음)")
    s["5_진입"] = {"status": "WARN" if any(x.startswith("WARN") for x in ent_ok) else "OK",
                   "tracks": entry, "notes": ent_ok}
    s["6_청산"] = {"status": "OK", "tracks": exit_}
    # 7 보고
    s["7_보고"] = {"status": "OK", "telegram_reporter": extra.get("telegram"),
                   "dashboard": extra.get("dashboard")}
    return s


def main() -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    audit = {"generated_at": NOW.isoformat(), "now_kst": NOW.strftime("%Y-%m-%d %H:%M:%S KST")}
    hbs = {k: heartbeat(v) for k, v in ACTIONS.items()}
    metas = {k: action_meta(v) for k, v in ACTIONS.items()}
    selfdev = selfdev_facts()
    shadows = shadow_facts()
    dashboard = jload(RESEARCH / "dashboard_lastgood.json", {}) or {}
    markets = {}
    states = {}
    stages = {}
    for mk in ("UP", "KR", "US"):
        db = db_facts(mk)
        sess = session_expectation(mk, NOW)
        tracks = track_facts(mk)
        hb = hbs["up_forward"] if mk == "UP" else hbs["kr" if mk == "KR" else "us"]
        meta = metas["up_forward" if mk == "UP" else ("kr" if mk == "KR" else "us")]
        collector = {}
        if mk == "UP":
            cur = jload(addir(ACTIONS["up_collect"]) / "state/collector_cursor.json", {}) or {}
            collector = {k: cur.get(k) for k in
                         ("total_cycles", "last_batch_processed", "last_batch_errors",
                          "last_unique_fetched", "last_missing_markets", "last_http_429_count",
                          "http_429_total", "http_requests_total", "last_net_errors",
                          "last_api_candle_requests")}
            if isinstance(collector.get("last_missing_markets"), list):
                collector["last_missing_markets_count"] = len(collector["last_missing_markets"])
                collector["last_missing_markets"] = collector["last_missing_markets"][:8]
            hb_collect = hbs["up_collect"]
        elif mk == "KR":
            cur = jload(addir(ACTIONS["kr"]) / "state/collector_cursor.json", {}) or {}
            collector = {k: cur.get(k) for k in
                         ("total_cycles", "universe_size", "last_batch_processed",
                          "last_batch_errors", "last_yahoo_requests", "last_yahoo_429",
                          "last_naver_targets", "last_naver_seconds", "last_run_at")}
            hb_collect = hbs["kr"]
        else:
            cur = jload(addir(ACTIONS["us"]) / "state/collector_cursor.json", {}) or {}
            qs = jload(addir(ACTIONS["us"]) / "state/queue_stats.json", {}) or {}
            collector = {k: cur.get(k) for k in
                         ("total_cycles", "universe_size", "last_batch_processed",
                          "last_batch_errors", "last_batch_throttled", "last_avg_req_sec",
                          "fetch_cap", "last_run_at")}
            collector.update({k: qs.get(k) for k in
                              ("lag_research_median_s", "lag_other_median_s",
                               "lag_other_p90_s", "errors", "throttled")})
            hb_collect = hbs["us"]
        extra = {"collector": collector,
                 "telegram": jload(addir(ACTIONS["up_collect" if mk == "UP" else
                                                 ("kr" if mk == "KR" else "us")])
                                   / "state/telegram_reporter.json", {}) or {},
                 "dashboard": {"generated_at": dashboard.get(mk, {}).get("captured_at")
                               if isinstance(dashboard.get(mk), dict) else None}}
        if mk == "KR":
            extra["telegram"] = jload(addir(ACTIONS["kr"]) / "state/telegram_reporter.json", {}) or {}
        if mk == "US":
            extra["telegram"] = jload(addir(ACTIONS["us"]) / "state/telegram_reporter.json", {}) or {}
        markets[mk] = {"db": db, "session": sess, "tracks": tracks,
                       "collector": collector, "heartbeat": hb,
                       "heartbeat_collector": hb_collect, "meta": meta}
        states[mk] = classify(mk, db, sess, tracks, hb, meta)
        stages[mk] = seven_stage(mk, db, sess, tracks, hb, meta, extra)
        # 락경합·시드실패는 자가발전/전진 장부 오류로 보강
        if selfdev.get("rotation_errors_24h"):
            states[mk]["evidence"]["락경합_자가발전_24h"] = selfdev["rotation_errors_24h"]

    # UP 자가발전 prod 정지(3시장 공통 엔진이지만 UP만 멈춰 있음)
    prod = selfdev.get("prod") or {}
    audit["selfdev"] = selfdev
    audit["shadows"] = shadows
    audit["heartbeats"] = hbs
    audit["actions_meta"] = metas
    audit["markets"] = markets
    audit["states"] = states
    audit["seven_stage"] = stages
    audit["dashboard_lastgood"] = dashboard

    # 3시장 요약(=보고서용 최소 수치)
    audit["summary"] = {
        mk: {
            "rows": markets[mk]["db"].get("rows"),
            "symbols": markets[mk]["db"].get("symbols_with_candles"),
            "last_bar": markets[mk]["db"].get("last_bar"),
            "last_bar_age_min": markets[mk]["db"].get("last_bar_age_min"),
            "session": markets[mk]["session"]["reason"],
            "states": states[mk]["states"],
            "tracks": {k: {"signals": v.get("signals_detected"), "closed": v.get("n_closed"),
                           "avg_pnl_pct": v.get("avg_pnl_pct")}
                       for k, v in markets[mk]["tracks"].items()},
        } for mk in ("UP", "KR", "US")
    }

    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    old = jload(OUT_JSON, {}) or {}
    old["audit"] = audit
    OUT_JSON.write_text(json.dumps(old, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({
        "out": str(OUT_JSON.relative_to(WS)),
        "bytes": OUT_JSON.stat().st_size,
        "summary": audit["summary"],
    }, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
