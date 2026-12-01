#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p66_track_a_healthcheck.py — 제66차 트랙A(지시서 2부 우선순위 5-B): 운영 이상 자동 감지.

무과금(AI 호출 0) · 표준 라이브러리만 · 읽기 전용. 3시장(UP/KR/US)을 섞지 않고 각각 판정한다.
예약 등록은 하지 않는다(이 스크립트는 진단용이며, 등록은 승인 후 별도).

감지 항목(13개, 요구 10개 이상)
  HC01 하트비트 공백(액션별, 거래시간 겹침만)       HC08 자가발전 락·CANTOPEN 오류(24h)
  HC02 하트비트 최신성(액션별)                      HC09 rotation 중단·예산정지 비율 + UP prod 정지
  HC03 GEN3 day_seed 실패                            HC10 전진 트랙 예산 초과(runtime > 한도)
  HC04 GEN3 연속 0종목 스캔                          HC11 원장(ledger) 연속 실패·경고
  HC05 UP 복제본(replica) 신선도·manifest            HC12 예약 check 실패 누적(check_fail_count)
  HC06 DB 행수·심볼·최신 봉(3시장 분리)              HC13 HTTP 429 비율·수집 오류
  HC07 fetch_log 봉 수 불일치(드리프트)              HC14 대시보드 발행 신선도
                                                     HC15 🛡️ 정지감시 액션 등록 상태

종료 코드: 0=전부 PASS, 1=WARN 있음, 2=DEGRADED 있음(즉시 조치).
사용: python3 research/p66_track_a_healthcheck.py [--json PATH] [--quiet]
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
KST = timezone(timedelta(hours=9))
NOW = datetime.now(KST)

ACT = {
    "up_collect": "📈-업비트-모의투자-분석",
    "up_forward": "📊-업비트-전진검증-채점",
    "kr": "🇰🇷-한국주식-패턴-분석",
    "us": "🇺🇸-미국주식-패턴-분석",
    "selfdev": "🔬-자가발전-패턴-연구",
    "up_shadow": "🔬-up-shadow-수신정렬-연구",
    "p1p2": "🔬-p1-p2-독립-shadow-전진",
    "guard": "🛡️-파이프라인-정지-감시",
}
FIVE_MIN = ("up_collect", "up_forward", "kr", "us", "up_shadow", "p1p2")
HB_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) KST\t(.*)$")


def adir(key: str) -> Path:
    return WS / "scheduled-actions" / ACT[key]


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def hb_rows(key: str):
    p = adir(key) / "state" / "check_heartbeat.log"
    out = []
    try:
        for line in p.read_text(encoding="utf-8", errors="replace").strip().split("\n"):
            m = HB_RE.match(line)
            if m:
                out.append((datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST),
                            m.group(2)))
    except Exception:
        pass
    if not out:
        # 하트비트 로그를 쓰지 않는 액션(🔬 p1·p2)은 ticks.jsonl 의 run_at 을 쓴다
        p2 = adir(key) / "state" / "ticks.jsonl"
        try:
            for line in p2.read_text(encoding="utf-8", errors="replace").strip().split("\n"):
                if not line.strip():
                    continue
                d = json.loads(line)
                at = d.get("run_at")
                if at:
                    out.append((datetime.fromisoformat(at).astimezone(KST),
                                "tick:%s" % d.get("outcome")))
        except Exception:
            pass
        out.sort(key=lambda r: r[0])
    return out


def session_open_market(market: str, t: datetime) -> bool:
    if market == "UP":
        return True
    if market == "KR":
        return t.weekday() < 5 and (9 * 60 <= t.hour * 60 + t.minute <= 15 * 60 + 30)
    et = t.astimezone(timezone(timedelta(hours=-5)))
    return et.weekday() < 5 and (9 * 60 + 30 <= et.hour * 60 + et.minute <= 16 * 60)


def hb_gap_in_session(key: str, market: str, hours: float = 6.0) -> dict:
    rows = hb_rows(key)
    if len(rows) < 2:
        return {"ok": False, "reason": "heartbeat 없음"}
    since = NOW - timedelta(hours=hours)
    rows = [(t, s) for t, s in rows if t >= since]
    worst = {"minutes": 0.0, "from": None, "to": None}
    for (a, _), (b, _) in zip(rows, rows[1:]):
        minutes = (b - a).total_seconds() / 60.0
        if minutes <= 15:
            continue
        t = a
        overlap = False
        while t <= b:
            if session_open_market(market, t):
                overlap = True
                break
            t += timedelta(minutes=5)
        if overlap and minutes > worst["minutes"]:
            worst = {"minutes": round(minutes, 1), "from": a.isoformat(), "to": b.isoformat()}
    return {"ok": True, "worst_gap_min": worst["minutes"], "worst": worst,
            "last_age_min": round((NOW - rows[-1][0]).total_seconds() / 60.0, 1),
            "last_state": rows[-1][1]}


def check(rows, cid, title, status, value, threshold, market="UP", evidence=""):
    rows.append({"id": cid, "title": title, "market": market, "status": status,
                 "value": value, "threshold": threshold, "evidence": evidence})


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=str(RESEARCH / ".p66_track_a" / "healthcheck.json"))
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args()
    t0 = time.monotonic()
    rows = []
    data = {"run_at": NOW.isoformat(), "items": rows}

    # HC01/02 하트비트
    for key in FIVE_MIN:
        market = {"up_collect": "UP", "up_forward": "UP", "kr": "KR", "us": "US",
                  "up_shadow": "UP", "p1p2": "UP"}[key]
        g = hb_gap_in_session(key, market, hours=6.0)
        if not g.get("ok"):
            check(rows, "HC01", "하트비트 공백", "DEGRADED", None, "<=15분", market,
                  "%s: %s" % (ACT[key], g.get("reason")))
            continue
        worst = g["worst_gap_min"]
        st = "PASS" if worst <= 15 else ("WARN" if worst <= 30 else "DEGRADED")
        check(rows, "HC01", "하트비트 공백(6h·거래시간)", st, worst, "<=15분", market,
              "%s 최악 %s→%s" % (ACT[key], g["worst"]["from"], g["worst"]["to"]))
        age = g["last_age_min"]
        st2 = "PASS" if age <= 12 else ("WARN" if age <= 30 else "DEGRADED")
        check(rows, "HC02", "하트비트 최신성", st2, age, "<=12분", market,
              "%s last=%s %s" % (ACT[key], age, g["last_state"]))

    # HC03/04 GEN3 스캔 상태
    gen3 = jload(adir("up_forward") / "state" / "forward_trades_gen3.json", {}) or {}
    ls = gen3.get("last_scan") or {}
    seed = ls.get("day_seed") or {}
    seed_ok = bool(seed.get("ok"))
    today = NOW.strftime("%Y-%m-%dT00:00:00")
    seed_day_ok = str(seed.get("day_start", ""))[:10] == today[:10]
    check(rows, "HC03", "GEN3 day_seed 집계", "PASS" if (seed_ok and seed_day_ok) else "DEGRADED",
          {"ok": seed_ok, "day_start": seed.get("day_start"), "symbols": seed.get("symbols"),
           "refs": seed.get("refs")}, "ok=true & 오늘 자정 시드", "UP",
          json.dumps(ls.get("day_seed"), ensure_ascii=False))
    scanned = ls.get("scanned")
    universe = ls.get("universe")
    zero = (scanned == 0) or (scanned is not None and universe and scanned < universe * 0.1)
    # 연속 0종목은 이 검사기의 자체 이력으로 센다(운영 상태에는 마지막 스캔만 남기 때문)
    prev = jload(args.json, {}) or {}
    hist = (prev.get("scan_streak") or {}).get("history") or []
    hist.append({"at": ls.get("at") or NOW.isoformat(), "scanned": scanned, "universe": universe})
    hist = hist[-60:]
    streak = 0
    for row in reversed(hist):
        if row.get("scanned") == 0:
            streak += 1
        else:
            break
    data["scan_streak"] = {"history": hist, "zero_streak": streak}
    check(rows, "HC04", "GEN3 연속 0종목 스캔", "DEGRADED" if streak >= 2 or zero else "PASS",
          {"scanned": scanned, "universe": universe, "truncated": ls.get("truncated"),
           "zero_streak_self_history": streak},
          "scanned >= universe*0.1 & 연속 0 < 2회", "UP",
          "new_signals=%s hot=%s" % (ls.get("new_signals"), ls.get("hot")))
    # 같은 판정을 ZVOL/GEN2 에도(비-GEN3 트랙이 조용히 0으로 눌리지 않게)
    for f, name in (("forward_trades_zvol.json", "UP_ZVOL_GATE"),
                    ("forward_trades_gen2.json", "UPBIT_GEN2")):
        d = jload(adir("up_forward") / "state" / f, {}) or {}
        l2 = d.get("last_scan") or {}
        ok = not (l2.get("scanned") == 0)
        check(rows, "HC04", "0종목 스캔(%s)" % name, "PASS" if ok else "DEGRADED",
              {"scanned": l2.get("scanned"), "universe": l2.get("universe")},
              "scanned > 0", "UP")

    # HC05 UP 복제본 신선도
    updir = adir("up_collect") / "state"
    rep = updir / "upbit_1m.replica.db"
    man = updir / "upbit_1m.db.replica.json"
    if rep.exists():
        age_min = (NOW.timestamp() - rep.stat().st_mtime) / 60.0
        st = "PASS" if age_min <= 30 else ("WARN" if age_min <= 60 else "DEGRADED")
        check(rows, "HC05", "UP 복제본 신선도", st, round(age_min, 1), "<=30분", "UP",
              "manifest %s" % ("있음" if man.exists() else "없음"))
    else:
        check(rows, "HC05", "UP 복제본 신선도", "WARN", None, "<=30분", "UP", "복제본 파일 없음")
    for mk, key, dbn in (("KR", "kr", "kr_1m"), ("US", "us", "us_1m")):
        man = adir(key) / "state" / (dbn + ".db.replica.json")
        check(rows, "HC05", "%s 복제본 manifest" % mk, "INFO" if not man.exists() else "PASS",
              man.exists(), "manifest 존재", mk,
              "없으면 원본 DB 직접 읽기(경합 위험)" if not man.exists() else "")

    # HC06 DB 행수·최신 봉(3시장 분리)
    for mk, key, dbn, symcol in (("UP", "up_collect", "upbit_1m.db", "market"),
                                 ("KR", "kr", "kr_1m.db", "symbol"),
                                 ("US", "us", "us_1m.db", "symbol")):
        p = adir(key) / "state" / dbn
        if not p.exists():
            check(rows, "HC06", "DB 존재", "DEGRADED", None, "존재", mk, str(p))
            continue
        try:
            c = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=3)
            n = c.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
            syms = c.execute("SELECT COUNT(DISTINCT %s) FROM candles_1m" % symcol).fetchone()[0]
            mx = c.execute("SELECT MAX(ts_%s) FROM candles_1m"
                           % ("kst" if mk == "UP" else "utc")).fetchone()[0]
            c.close()
            if mk == "UP":
                last = datetime.strptime(str(mx)[:16], "%Y-%m-%dT%H:%M").replace(tzinfo=KST)
            else:
                last = datetime.fromtimestamp(int(mx), KST)
            age = (NOW - last).total_seconds() / 60.0
            open_now = session_open_market(mk, NOW)
            if open_now and age > 12:
                st = "WARN" if age <= 30 else "DEGRADED"
            else:
                st = "PASS"
            check(rows, "HC06", "행수·심볼·최신 봉", st,
                  {"rows": n, "symbols": syms, "last_bar": last.isoformat(), "age_min": round(age, 1)},
                  "0 < rows · 장중 age<=12분", mk,
                  "장중=%s" % open_now)
        except sqlite3.Error as exc:
            check(rows, "HC06", "DB 읽기", "DEGRADED", None, "읽기 가능", mk,
                  "%s: %s" % (type(exc).__name__, exc))

    # HC07 fetch_log 드리프트
    for mk, key, dbn in (("UP", "up_collect", "upbit_1m.db"), ("KR", "kr", "kr_1m.db"),
                         ("US", "us", "us_1m.db")):
        p = adir(key) / "state" / dbn
        try:
            c = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=3)
            n = c.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
            saved = c.execute("SELECT COALESCE(SUM(candles_saved),0) FROM fetch_log").fetchone()[0]
            c.close()
            pct = (n - saved) / n * 100.0 if n else 0.0
            st = "PASS" if abs(pct) <= 5 else ("WARN" if abs(pct) <= 10 else "DEGRADED")
            check(rows, "HC07", "fetch_log 봉 수 불일치", st, round(pct, 2), "|Δ|<=5%", mk,
                  "rows=%d saved=%d" % (n, saved))
        except sqlite3.Error as exc:
            check(rows, "HC07", "fetch_log 봉 수 불일치", "WARN", None, "|Δ|<=5%", mk, str(exc)[:120])

    # HC08 자가발전 락·CANTOPEN
    kp = adir("selfdev") / "state" / "knowledge.db"
    rot = {}
    try:
        c = sqlite3.connect("file:%s?mode=ro" % kp, uri=True, timeout=3)
        day_ago = (NOW - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
        err24 = c.execute("SELECT COUNT(*) FROM rotation_errors WHERE created_at >= ?",
                          (day_ago,)).fetchone()[0]
        errs = [{"at": r[0], "msg": r[1]} for r in c.execute(
            "SELECT created_at, exc_message FROM rotation_errors ORDER BY created_at DESC LIMIT 3")]
        status24 = dict(c.execute(
            "SELECT status, COUNT(*) FROM rotation_runs WHERE started_at >= ? GROUP BY status",
            (day_ago,)).fetchall())
        prod = {r[0]: r[1] for r in c.execute(
            "SELECT market, value FROM prod_state WHERE key='last_scan_at'")}
        c.close()
        st = "PASS" if err24 == 0 else ("WARN" if err24 <= 2 else "DEGRADED")
        check(rows, "HC08", "자가발전 락·CANTOPEN 오류(24h)", st, err24, "0건", "UP",
              json.dumps(errs, ensure_ascii=False))
        tot = sum(status24.values()) or 1
        bad = status24.get("interrupted", 0) + status24.get("error", 0)
        st2 = "PASS" if bad / tot <= 0.1 else ("WARN" if bad / tot <= 0.25 else "DEGRADED")
        check(rows, "HC09", "rotation 중단·오류 비율(24h)", st2, round(bad / tot * 100, 1),
              "<=10%", "UP", json.dumps(status24, ensure_ascii=False))
        for m, v in prod.items():
            try:
                age_h = (NOW - datetime.strptime(v[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST)
                         ).total_seconds() / 3600.0
            except Exception:
                age_h = None
            limit = 2.0 if m == "UP" else 6.0
            closed = m in ("KR", "US") and not session_open_market(m, NOW)
            if closed:
                st3 = "INFO"
            else:
                st3 = "PASS" if (age_h is not None and age_h <= limit) else "DEGRADED"
            check(rows, "HC09", "자가발전 prod last_scan(%s)" % m, st3,
                  None if age_h is None else round(age_h, 1), "<=%.0f시간" % limit, m,
                  "last_scan_at=%s%s" % (v, " (장외)" if closed else ""))
    except sqlite3.Error as exc:
        check(rows, "HC08", "자가발전 락·CANTOPEN 오류(24h)", "WARN", None, "0건", "UP",
              "%s: %s" % (type(exc).__name__, exc))

    # HC10 전진 트랙 예산
    for f, market in (("📊-업비트-전진검증-채점", "UP"), ("🇰🇷-한국주식-패턴-분석", "KR"),
                      ("🇺🇸-미국주식-패턴-분석", "US")):
        d = WS / "scheduled-actions" / f / "state"
        for st_file in sorted(d.glob("forward_trades_*.json")):
            st = jload(st_file, {}) or {}
            status = st.get("last_status") or {}
            over = bool(status.get("budget_exceeded"))
            rt = status.get("runtime_ms")
            check(rows, "HC10", "전진 트랙 예산(%s)" % st_file.name, "WARN" if over else "PASS",
                  {"runtime_ms": rt, "budget_exceeded": over}, "budget_exceeded=false", market,
                  "at %s" % status.get("at"))

    # HC11 원장 상태
    for market, rel in (("UP", "📊-업비트-전진검증-채점"), ("KR", "🇰🇷-한국주식-패턴-분석"),
                        ("US", "🇺🇸-미국주식-패턴-분석")):
        lh = jload(WS / "scheduled-actions" / rel / "state" / "ledger_health.json", {}) or {}
        for name, v in (lh.get("tracks") or {}).items():
            st = "WARN" if (v.get("warn") or (v.get("consecutive_fail") or 0) > 0) else "PASS"
            check(rows, "HC11", "원장 연속 실패(%s)" % name, st,
                  v.get("consecutive_fail"), "0", market, "last_error=%s" % v.get("last_error"))

    # HC12 예약 check 실패
    for key in FIVE_MIN + ("selfdev",):
        meta = jload(adir(key) / "meta.json", {}) or {}
        cf = meta.get("check_fail_count") or 0
        last_failed = meta.get("last_failed_check_run_at")
        fresh_fail = False
        if last_failed:
            try:
                fresh_fail = (NOW - datetime.fromisoformat(
                    last_failed.replace("Z", "+00:00"))).total_seconds() < 3600
            except Exception:
                fresh_fail = False
        st = "DEGRADED" if (cf >= 3 or fresh_fail) else ("WARN" if cf else "PASS")
        check(rows, "HC12", "예약 check 실패 누적", st,
              {"count": cf, "last_failed": last_failed}, "count<3 & 1시간 내 실패 없음",
              "UP" if key.startswith("up") or key == "selfdev" else key.upper(),
              ACT[key])

    # HC13 429·수집 오류
    cur = jload(adir("up_collect") / "state" / "collector_cursor.json", {}) or {}
    req = cur.get("http_requests_total") or 0
    n429 = cur.get("http_429_total") or 0
    pct = (n429 / req * 100.0) if req else 0.0
    st = "PASS" if pct <= 1.0 else ("WARN" if pct <= 3.0 else "DEGRADED")
    check(rows, "HC13", "UP HTTP 429 비율", st, round(pct, 3), "<=1%", "UP",
          "429=%s / req=%s · 최근 배치 오류=%s" % (n429, req, cur.get("last_batch_errors")))
    for mk, key in (("KR", "kr"), ("US", "us")):
        cur2 = jload(adir(key) / "state" / "collector_cursor.json", {}) or {}
        errs = cur2.get("last_batch_errors", 0)
        thr = cur2.get("last_batch_throttled", 0)
        st = "PASS" if (errs or 0) == 0 and (thr or 0) == 0 else "WARN"
        check(rows, "HC13", "%s 수집 오류·스로틀" % mk, st,
              {"errors": errs, "throttled": thr}, "0/0", mk,
              "last_run=%s" % cur2.get("last_run_at"))

    # HC14 대시보드 신선도 — 푸시 단계가 쓰는 액션 state 의 last-good 파일을 본다
    dlg = jload(adir("up_forward") / "state" / "dashboard_lastgood.json", {}) or {}
    cap = None
    for mk in ("upbit", "kr", "us"):
        v = dlg.get(mk)
        if isinstance(v, dict) and v.get("captured_at"):
            cap = v["captured_at"] if cap is None else max(cap, v["captured_at"])
    if cap:
        try:
            age = (NOW - datetime.fromisoformat(cap).replace(tzinfo=KST)).total_seconds() / 60.0
            st = "PASS" if age <= 15 else ("WARN" if age <= 45 else "DEGRADED")
            check(rows, "HC14", "대시보드 발행 신선도", st, round(age, 1), "<=15분", "ALL", cap)
        except Exception:
            check(rows, "HC14", "대시보드 발행 신선도", "WARN", None, "<=15분", "ALL", cap)
    else:
        check(rows, "HC14", "대시보드 발행 신선도", "WARN", None, "<=15분", "ALL", "captured_at 없음")

    # HC15 정지감시 액션 등록 상태(현재 draft: next_run_at 없음 = 매 회차 실행되지 않음)
    gmeta = jload(adir("guard") / "meta.json", {}) or {}
    registered = bool(gmeta.get("next_run_at"))
    check(rows, "HC15", "🛡️ 파이프라인 정지 감시 등록", "PASS" if registered else "WARN",
          registered, "registered=true", "ALL",
          "next_run_at=%s · last_check_execution_key=%r" % (
              gmeta.get("next_run_at"), gmeta.get("last_check_execution_key")))
    # 이 액션의 감시 범위: 대시보드 status.json 1개뿐(GEN3 시드·0스캔·429·락은 못 잡음)
    check(rows, "HC15", "🛡️ 감시 범위(항목 수)", "INFO", 1, ">=10",
          "ALL", "status.json generated_at 신선도 1개 항목만 감시")

    data["counts"] = {s: sum(1 for r in rows if r["status"] == s)
                      for s in ("PASS", "WARN", "DEGRADED", "INFO")}
    data["verdict"] = ("DEGRADED" if data["counts"]["DEGRADED"]
                       else ("WARN" if data["counts"]["WARN"] else "PASS"))
    data["elapsed_s"] = round(time.monotonic() - t0, 2)
    out = Path(args.json)
    out.parent.mkdir(parents=True, exist_ok=True)
    old = jload(out, {}) or {}
    history = old.get("history") or []
    history.append({"run_at": data["run_at"], "verdict": data["verdict"],
                    "counts": data["counts"], "elapsed_s": data["elapsed_s"]})
    data["history"] = history[-50:]
    out.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    if not args.quiet:
        for r in rows:
            mark = {"PASS": "OK  ", "WARN": "WARN", "DEGRADED": "DEGR", "INFO": "INFO"}[r["status"]]
            print("%s %s %-28s %s" % (mark, r["id"], r["title"], json.dumps(
                r["value"], ensure_ascii=False)[:110]))
        print("\nverdict=%s counts=%s elapsed=%.2fs -> %s" % (
            data["verdict"], data["counts"], data["elapsed_s"], out))
    return 0 if data["verdict"] == "PASS" else (2 if data["verdict"] == "DEGRADED" else 1)


if __name__ == "__main__":
    sys.exit(main())
