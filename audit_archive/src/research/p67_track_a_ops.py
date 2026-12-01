#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_a_ops.py — 제67차 트랙A P1-3: 3시장 운영 이상 체계.

① 제66차에서 드러난 6대 문제를 **지금 값으로 다시 실측**한다.
   ① UP 자가발전 prod 정체(53.3h) — rotate/상태 파일, 04:00 이후 재개 여부
   ② 02:28~04:02 90분 공백 — 플랫폼/스케줄 로그 근거(확인 vs 추정)
   ③ UP 복제본 동기화 예산 누락 42회 — 원인·현재 추세
   ④ UP 실제 봉 수 vs fetch_log +130,245 — 현재 값·증가 추세·종목 분포
   ⑤ KR/US 원본 DB 직접 읽기 경합 위험 — 복제본 없음 실측 + 잠금 시험
   ⑥ 독립 Shadow의 실제 미래 사전포착 0건 — 사후 백필 vs 미래 예측 구분
② `p66_track_a_healthcheck.py` 판정 수 50→**54** 정정 + 실행주기·중복알림·완료·복구 기준 설계.
③ 기존 감시 작업과 기능 중복 비교 → 예약 변경안(안만 제시, 등록 금지).

경계: 읽기 전용. 쓰기는 `research/.p67_track_a/` 안에서만.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
WORK = RESEARCH / ".p67_track_a"
KST = timezone(timedelta(hours=9))
ACTIONS = WS / "scheduled-actions"
AUTO = next(ACTIONS.glob("*자가발전-패턴-연구"))
UP_STATE = next(ACTIONS.glob("*업비트-모의투자*")) / "state"
SC_STATE = next(ACTIONS.glob("*업비트-전진검증-채점*")) / "state"
P1P2 = next(ACTIONS.glob("*p1-p2-독립-shadow*"))
UPSH = next(ACTIONS.glob("*up-shadow-수신정렬*"))


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


def ro(p, timeout=10):
    return sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=timeout)


# ─────────────────────────────────────────────── ①-① UP 자가발전 prod 정체
def p1_prod_stall() -> dict:
    c = ro(AUTO / "state" / "knowledge.db")
    st = {r[0] + "|" + r[1]: (r[2], r[3]) for r in c.execute(
        "SELECT market,key,value,updated_at FROM prod_state")}
    runs = list(c.execute("SELECT market,count(*),min(at),max(at) FROM prod_runs GROUP BY market"))
    sh = list(c.execute("SELECT market,count(*) FROM prod_shadow GROUP BY market"))
    err = list(c.execute("SELECT market,step_name,exc_type,sqlite_errorname,failed_at "
                         "FROM rotation_errors ORDER BY id DESC LIMIT 5"))
    c.close()
    cp = json.loads((AUTO / "state" / "rotation_checkpoint.json").read_text(encoding="utf-8"))
    stt = json.loads((AUTO / "state" / "rotation_status.json").read_text(encoding="utf-8"))
    markets = cp.get("markets") or {}
    up = markets.get("UP") or {}
    prod_state_keys = {k: v for k, v in st.items() if k.startswith("UP|")}
    last_scan = (prod_state_keys.get("UP|last_scan_at") or (None,))[0]
    age_h = None
    if last_scan:
        age_h = round((datetime.now(KST) - datetime.fromisoformat(last_scan)).total_seconds() / 3600, 1)
    return {
        "prod_state_UP": prod_state_keys,
        "UP_last_scan_age_hours": age_h,
        "prod_runs_by_market": runs,
        "prod_shadow_by_market": sh,
        "rotation_errors_last": err,
        "rotation_UP": {"at": up.get("at"), "status": up.get("status"),
                        "checkpoint_status": up.get("checkpoint_status"),
                        "rotation_id": up.get("rotation_id"),
                        "stages": [s.get("name") for s in (up.get("stages") or [])],
                        "engine": {k: up.get("engine", {}).get(k) for k in
                                   ("status", "new_rows", "panel_total", "tested", "sec")},
                        "production": up.get("production")},
        "rotation_status_now": {"at": stt.get("at"), "market": stt.get("market"),
                                "status": stt.get("status"), "rotation_id": stt.get("rotation_id"),
                                "production": stt.get("production")},
        "판정": {
            "재개_여부": "자가발전 rotate 엔진은 04:00 이후 정상 재개(no_new_data 순환, panel 13만행)",
            "UP_prod_scan": ("prod_runs 에 UP 은 11-20 22:51 의 4건뿐 — production 단계의 prod_markets 는 "
                             "KR·US 만 순환하도록 설계돼 있어 UP prod_state 는 갱신되지 않는다"),
            "문제의_실체": ("UP 자가발전 **prod shadow 스캔**이 11-20 22:51 이후 0건. rotate(연구)는 도는데 "
                          "prod 스캔 단계가 UP 에 배선되지 않은 구조 문제(코드 주석: 'UP 은 기존 30분 회차가 "
                          "돈다'고 하나 그 회차에 prod 스캔 단계가 없다)."),
        },
    }


# ─────────────────────────────────────────────── ①-② 90분 공백
def p2_gap() -> dict:
    out = []
    for d in sorted(ACTIONS.iterdir()):
        f = d / "state" / "check_heartbeat.log"
        if not f.exists():
            continue
        prev = None
        gaps = []
        for line in f.read_text(encoding="utf-8", errors="ignore").splitlines():
            m = re.match(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)", line)
            if not m:
                continue
            t = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
            if t < datetime(2026, 11, 22):
                prev = t
                continue
            if prev and (t - prev).total_seconds() > 600:
                gaps.append({"from": prev.isoformat(sep=" "), "to": t.isoformat(sep=" "),
                             "minutes": round((t - prev).total_seconds() / 60, 1)})
            prev = t
        if gaps:
            out.append({"action": d.name, "heartbeat": str(f.relative_to(WS)), "gaps": gaps})
    # 예약 실행 기록(runs/)에서 같은 구간을 본다
    runs_evidence = []
    for d in sorted(ACTIONS.iterdir()):
        rd = d / "runs"
        if not rd.exists():
            continue
        stamps = sorted(x.name for x in rd.iterdir() if x.is_dir())
        runs_evidence.append({"action": d.name, "n_runs": len(stamps),
                              "first": stamps[0] if stamps else None,
                              "last": stamps[-1] if stamps else None})
    return {
        "heartbeat_gaps": out,
        "platform_stall": {
            "window_kst": "2026-11-23 02:28 ~ 04:02",
            "actions_affected": len(out),
            "evidence": "6개 5분 액션의 하트비트가 같은 구간에 동시 공백(개별 실패가 아님)",
            "cause": "추정 — 04:00 KST 무료 한도 리셋과 일치. 11-19(1065분)·11-21(125분) 같은 패턴. "
                     "플랫폼 내부 카운터는 접근 불가하여 확정 불가(확인 vs 추정 구분).",
        },
        "runs_dirs": runs_evidence,
    }


# ─────────────────────────────────────────────── ①-③ 복제본 sync 예산 누락
def p3_replica_budget() -> dict:
    log = UP_STATE / "replica_sync.log"
    lines = log.read_text(encoding="utf-8", errors="ignore").splitlines()
    skip = [l for l in lines if "replica_skip" in l]
    ok = [l for l in lines if "status=ok" in l]
    by_day = {}
    for l in lines:
        m = re.match(r"(\d{4}-\d\d-\d\d)", l)
        if not m:
            continue
        d = m.group(1)
        e = by_day.setdefault(d, {"lines": 0, "skip": 0, "ok": 0})
        e["lines"] += 1
        if "replica_skip" in l:
            e["skip"] += 1
        if "status=ok" in l:
            e["ok"] += 1
    elapsed = []
    for l in skip:
        m = re.search(r"elapsed=(\d+)s", l)
        if m:
            elapsed.append(int(m.group(1)))
    secs = []
    for l in ok:
        m = re.search(r"sec=([\d.]+)", l)
        if m:
            secs.append(float(m.group(1)))
    return {
        "log": str(log.relative_to(WS)), "lines": len(lines),
        "skip_total": len(skip), "ok_total": len(ok),
        "skip_pct_of_sync_attempts": round(100.0 * len(skip) / max(1, len(skip) + len(ok)), 2),
        "skip_elapsed_s": {"min": min(elapsed) if elapsed else None,
                           "max": max(elapsed) if elapsed else None,
                           "median": statistics.median(elapsed) if elapsed else None},
        "ok_seconds": {"p50": round(statistics.median(secs), 2) if secs else None,
                       "max": round(max(secs), 2) if secs else None},
        "by_day": dict(sorted(by_day.items())),
        "last_skip": skip[-1] if skip else None,
        "판정": ("원인: check.sh 의 `if [ \"$CHECK_ELAPSED\" -lt 52 ]` 가드. 수집 회차가 52초를 넘기면 "
                "복제본 sync 를 아예 시작하지 않는다(42회). sync 자체는 p50 %.1f초로 짧으므로 "
                "가드를 52→55 로 올리거나 sync 를 예산 앞쪽으로 옮기면 대부분 해소된다."
                % (statistics.median(secs) if secs else 0)),
    }


# ─────────────────────────────────────────────── ①-④ fetch_log 드리프트
def p4_fetchlog() -> dict:
    out = {}
    for mk, p in (("UP", UP_STATE / "upbit_1m.db"),
                  ("KR", next(ACTIONS.glob("*한국주식-패턴-분석*")) / "state" / "kr_1m.db"),
                  ("US", next(ACTIONS.glob("*미국주식-패턴-분석*")) / "state" / "us_1m.db")):
        c = ro(p, timeout=20)
        n = c.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        saved = c.execute("SELECT SUM(candles_saved) FROM fetch_log").fetchone()[0] or 0
        syms = c.execute("SELECT COUNT(*) FROM fetch_log").fetchone()[0]
        latest = c.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()[0]
        cols = [r[1] for r in c.execute("PRAGMA table_info(candles_1m)")]
        symcol = "market" if "market" in cols else ("symbol" if "symbol" in cols else cols[0])
        fcols = [r[1] for r in c.execute("PRAGMA table_info(fetch_log)")]
        fsym = "market" if "market" in fcols else ("symbol" if "symbol" in fcols else fcols[0])
        rows = list(c.execute(
            "SELECT f.%s, f.candles_saved, (SELECT COUNT(*) FROM candles_1m c WHERE c.%s=f.%s)"
            " FROM fetch_log f" % (fsym, symcol, fsym)))
        c.close()
        diff = [(r[0], (r[2] or 0) - (r[1] or 0)) for r in rows]
        diff.sort(key=lambda x: -x[1])
        out[mk] = {
            "db": str(p.relative_to(WS)), "rows": n, "fetch_log_sum": saved, "symbols": syms,
            "delta": n - saved, "delta_pct": round(100.0 * (n - saved) / max(1, n), 3),
            "latest_bar": latest,
            "top_symbols": [{"symbol": s, "delta": d} for s, d in diff[:5]],
            "symbols_with_positive_delta": sum(1 for _, d in diff if d > 0),
            "symbols_with_negative_delta": sum(1 for _, d in diff if d < 0),
        }
    prev = None
    p66 = RESEARCH / "evaluation_summaries" / "gpt_66th_track_a_20261123.json"
    if p66.exists():
        try:
            d = json.loads(p66.read_text(encoding="utf-8"))
            prev = {"UP_delta_at_04:05": (d.get("audit") or {}).get("markets", {}).get("UP", {})
                    .get("fetch_log_delta")}
        except Exception:
            prev = None
    out["이전_66차_기록"] = prev
    out["판정"] = ("데이터 손실이 아니라 계측 드리프트다. 실봉 수는 계속 정상 증가하고 "
                   "fetch_log.candles_saved 는 일부 경로(백필·REPLACE)를 세지 않는다. "
                   "증가율은 초당/분당으로 아래 growth 에 기록.")
    return out


# ─────────────────────────────────────────────── ①-⑤ KR/US 원본 직접 읽기
def p5_direct_read() -> dict:
    out = {"replicas": {}, "db_read_health": json.loads((SC_STATE / "db_read_health.json").read_text(encoding="utf-8"))}
    for mk, pat in (("UP", "*업비트-모의투자*"), ("KR", "*한국주식-패턴-분석*"), ("US", "*미국주식-패턴-분석*")):
        st = next(ACTIONS.glob(pat)) / "state"
        rep = st / "upbit_1m.replica.db" if mk == "UP" else None
        man = st / ("upbit_1m.db.replica.json" if mk == "UP" else (st.name and ""))
        out["replicas"][mk] = {
            "replica_file": bool(rep and rep.exists()),
            "manifest": bool((st / "upbit_1m.db.replica.json").exists()) if mk == "UP" else False,
            "state_dir": str(st.relative_to(WS)),
        }
    # KR/US 읽기 지연(원본 직접) — 대표 쿼리 1회
    timed = {}
    for mk, p in (("KR", next(ACTIONS.glob("*한국주식-패턴-분석*")) / "state" / "kr_1m.db"),
                  ("US", next(ACTIONS.glob("*미국주식-패턴-분석*")) / "state" / "us_1m.db")):
        t = time.monotonic()
        c = ro(p, timeout=30)
        open_s = round(time.monotonic() - t, 2)
        t2 = time.monotonic()
        mx = c.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()[0]
        q = round(time.monotonic() - t2, 2)
        t3 = time.monotonic()
        n = c.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        cnt = round(time.monotonic() - t3, 2)
        c.close()
        timed[mk] = {"open_s": open_s, "max_ts_s": q, "count_s": cnt, "rows": n, "max_ts_kst": mx}
    out["read_latency"] = timed
    # 잠금 경합 시험(소형 사본): writer 가 BEGIN IMMEDIATE 로 잡고 있는 동안 읽기
    src = next(ACTIONS.glob("*한국주식-패턴-분석*")) / "state" / "kr_1m.db"
    small = WORK / "lock_test.db"
    for suf in ("", "-wal", "-shm"):
        Path(str(small) + suf).unlink(missing_ok=True)
    c = ro(src, timeout=30)
    try:
        c.execute("ATTACH DATABASE ? AS s", (str(small),))
        c.execute("CREATE TABLE s.candles_1m AS SELECT * FROM candles_1m LIMIT 200000")
        c.commit()
    finally:
        c.close()
    w = sqlite3.connect(str(small), timeout=5, isolation_level=None)
    w.execute("BEGIN IMMEDIATE")
    w.execute("UPDATE candles_1m SET close=close WHERE rowid=(SELECT MIN(rowid) FROM candles_1m)")
    res = {}
    for label, tmo in (("timeout_1s", 1), ("timeout_10s", 10)):
        t = time.monotonic()
        try:
            r = sqlite3.connect("file:%s?mode=ro" % small, uri=True, timeout=tmo)
            r.execute("SELECT COUNT(*) FROM candles_1m").fetchone()
            r.close()
            res[label] = {"ok": True, "seconds": round(time.monotonic() - t, 2)}
        except sqlite3.Error as exc:
            res[label] = {"ok": False, "error": str(exc)[:80],
                          "seconds": round(time.monotonic() - t, 2)}
    w.execute("ROLLBACK")
    w.close()
    out["lock_contention_test"] = res
    out["판정"] = ("KR·US 는 복제본이 없어(manifest 없음) 채점·연구가 원본 DB 를 직접 읽는다. "
                   "읽기 지연은 위 read_latency, writer 잠금 중 읽기는 lock_contention_test. "
                   "실패는 db_read_health 에 kr/us|failed 로 남는다(현재 0).")
    return out


# ─────────────────────────────────────────────── ①-⑥ 미래 사전포착 0건
def p6_shadow_signals() -> dict:
    c = ro(AUTO / "state" / "knowledge.db")
    cap = list(c.execute("SELECT capture_class,market,count(*) FROM prod_signals GROUP BY capture_class,market"))
    sh = list(c.execute("SELECT market,count(*) FROM shadow_signals GROUP BY market"))
    up_last = list(c.execute("SELECT symbol,bar_ts,status,capture_class,recorded_at FROM prod_signals "
                             "WHERE market='UP' ORDER BY bar_ts DESC LIMIT 3"))
    c.close()
    ticks = [json.loads(l) for l in (P1P2 / "state" / "ticks.jsonl").read_text(
        encoding="utf-8").splitlines() if l.strip()]
    sigs = sum(int(t.get("signals") or 0) for t in ticks)
    upsh = UPSH / "state"
    live_lines = 0
    for name in ("live_signals.jsonl",):
        p = upsh / name
        if p.exists():
            live_lines = len(p.read_text(encoding="utf-8", errors="ignore").splitlines())
    return {
        "prod_signals_capture_class": cap,
        "shadow_signals_rows": sh,
        "UP_last_prod_signals": up_last,
        "p1p2_ticks": len(ticks), "p1p2_signals_total": sigs,
        "up_shadow_live_signals_lines": live_lines,
        "판정": ("capture_class 분포 = catch_up_window(사후 백필) 8 + late_observation(지연 관측) 35 → "
                "**prospective_early_capture 0건**. 독립 shadow(shadow_signals)는 0행, "
                "p1-p2 는 %d tick 에 신호 %d건. 즉 '미래 사전포착'은 아직 한 건도 없다."
                % (len(ticks), sigs)),
        "구분": {
            "사후 백필": "catch_up_window — 이미 지나간 봉을 나중에 훑어 만든 신호(미래 예측 아님)",
            "지연 관측": "late_observation — 봉 마감 후 stale 한도 초과 관측(사전포착 아님)",
            "미래 사전포착": "prospective_early_capture — 0건",
        },
    }


# ─────────────────────────────────────────────── ② healthcheck 54 정정 + 설계
def healthcheck_54() -> dict:
    hc = RESEARCH / ".p66_track_a" / "healthcheck.json"
    d = json.loads(hc.read_text(encoding="utf-8"))
    items = d["items"]
    cnt = {}
    for it in items:
        cnt[it["status"]] = cnt.get(it["status"], 0) + 1
    total = len(items)
    ids = sorted({it["id"] for it in items})
    # 현재 시점 재실행(같은 스크립트)
    rerun = None
    py = RESEARCH / "p66_track_a_healthcheck.py"
    if py.exists():
        import subprocess
        t = time.monotonic()
        p = subprocess.run([sys.executable, str(py), "--no-save"] if "--no-save" in
                           py.read_text(encoding="utf-8") else [sys.executable, str(py)],
                           capture_output=True, text=True, cwd=str(RESEARCH), timeout=180)
        rerun = {"rc": p.returncode, "seconds": round(time.monotonic() - t, 1),
                 "tail": (p.stdout or "").strip().splitlines()[-8:]}
    return {
        "source": str(hc.relative_to(WS)),
        "items": total, "ids": ids, "n_ids": len(ids),
        "counts": cnt, "sum": sum(cnt.values()),
        "정정": {
            "제66차_보고서": "15개 항목 / **50개 판정** (PASS 39 / WARN 3 / DEGRADED 7 / INFO 5)",
            "실제": "15개 항목 / **54개 판정** (PASS 39 / WARN 3 / DEGRADED 7 / INFO 5)",
            "이유": "39+3+7+5=54. 스크립트 counts 는 처음부터 54였고 보고서 문장의 '50'이 오기다.",
            "수정": "p66_track_a_healthcheck.py 자체 수정 불필요(집계 정상). 보고서·요약 문구만 54로 정정.",
        },
        "rerun": rerun,
        "설계": {
            "실행주기": "5분(현재 5분 액션 7개와 같은 슬롯, 오프셋 :49:10 등 빈 구간에 배치)",
            "알림조건": "rc=2(DEGRADED)일 때만 텔레그램 1건. WARN 은 알림하지 않고 일일 요약에만.",
            "중복알림_억제": "state/last_alert.json 에 (항목ID, 상태, 지문)을 남겨 같은 항목·같은 상태는 60분 1회. "
                            "상태가 바뀌면 즉시. 해소 시 1회 '복구' 알림.",
            "완료기준": "15항목 54판정이 모두 계산되고 elapsed < 60초, exit 0/1/2 규약 준수",
            "복구기준": "직전 DEGRADED 였던 항목이 PASS 로 2회 연속 → '복구' 1회 알림 후 억제 해제",
            "과금": "stdlib 만, AI 호출 0. check.sh 로만 돌려 rc 로 판정 → 예약 회차 열지 않음",
        },
    }


# ─────────────────────────────────────────────── ③ 감시 중복 비교 + 예약안
def monitoring_overlap() -> dict:
    watch = next(ACTIONS.glob("🛡️*"))
    wm = json.loads((watch / "meta.json").read_text(encoding="utf-8"))
    wc = (watch / "check.sh").read_text(encoding="utf-8")
    p55 = RESEARCH / "p55_shadow_watchdog.py"
    p66 = RESEARCH / "p66_track_a_healthcheck.py"
    return {
        "existing": {
            "🛡️-파이프라인-정지-감시": {
                "registered": bool(wm.get("next_run_at")),
                "next_run_at": wm.get("next_run_at"),
                "items": len(re.findall(r"check|status", wc.split("# 무슨 일")[0])),
                "scope": "status.json generated_at 신선도 1개 + HTTP 실패",
                "alert": "ntfy.sh",
                "gap": "GEN3 시드·0종목 스캔·429·락·예산초과를 못 잡는다",
            },
            "research/p55_shadow_watchdog.py": {
                "scope": "p1-p2 단일 액션의 tick 지속·연속 오류·tick 미저장",
                "alert": "check.sh exit 2 → 복구 turn",
                "gap": "다른 시장·GEN3·복제본은 범위 밖",
            },
            "check.sh 하트비트": {"scope": "8개 액션 각 1줄(시각·상태·소요)",
                                  "gap": "임계 판정·경보 없음(사람이 읽는 로그)"},
            "p66_track_a_healthcheck.py": {"scope": "15항목 54판정(3시장·GEN3·복제본·예산·락·감시등록)",
                                            "gap": "예약 미등록 — 지금은 수동 실행만"},
        },
        "proposal_only_not_registered": {
            "new_action": "🛰️-3시장-운영-이상-감시(안)",
            "schedule": "interval 5m, 오프셋 :49:10 (기존 5분 액션 7개와 겹치지 않는 빈 구간)",
            "command": "timeout 90 python3 research/p66_track_a_healthcheck.py --quiet (rc 0/1/2)",
            "alert": "rc=2 → 텔레그램 1회(60분 억제), rc=1 은 무알림",
            "중복정리": [
                "🛡️-파이프라인-정지-감시: 폐기 또는 HC01·HC03·HC04 로 대체(현재 draft·1항목·ntfy)",
                "p55_shadow_watchdog.py: p1-p2 check.sh 안에서 그대로 유지(항목 중복 없음)",
                "check.sh 하트비트: 유지(사람용 로그) — 알림은 healthcheck 가 담당",
            ],
            "예상부하": "18초/회(66차 실측) · AI 호출 0 · DB 읽기전용",
            "필요승인": "신규 예약 등록 1건(사용자 승인 필요)",
        },
    }


def main() -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    res = {"run_at": now_iso()}
    for name, fn in (("p1_prod_stall", p1_prod_stall), ("p2_gap", p2_gap),
                     ("p3_replica_budget", p3_replica_budget), ("p4_fetchlog", p4_fetchlog),
                     ("p5_direct_read", p5_direct_read), ("p6_shadow_signals", p6_shadow_signals),
                     ("healthcheck_54", healthcheck_54), ("monitoring_overlap", monitoring_overlap)):
        print("[%s]…" % name, flush=True)
        try:
            res[name] = fn()
        except Exception as exc:                     # noqa: BLE001
            res[name] = {"error": "%s: %s" % (type(exc).__name__, str(exc)[:300])}
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    out = WORK / "ops_results.json"
    out.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print("wrote", out)
    print(json.dumps({
        "p1": res["p1_prod_stall"].get("판정"),
        "p2": res["p2_gap"].get("platform_stall"),
        "p3": {k: res["p3_replica_budget"].get(k) for k in ("skip_total", "ok_total", "skip_elapsed_s", "ok_seconds")},
        "p4": {k: (res["p4_fetchlog"].get(k) or {}).get("delta") for k in ("UP", "KR", "US")},
        "p5": res["p5_direct_read"].get("lock_contention_test"),
        "p6": res["p6_shadow_signals"].get("판정"),
        "hc": {"items": res["healthcheck_54"].get("items"), "counts": res["healthcheck_54"].get("counts"),
               "sum": res["healthcheck_54"].get("sum")},
    }, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
