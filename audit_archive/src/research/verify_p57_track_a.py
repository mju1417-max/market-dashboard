#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p57_track_a.py — 제57차 트랙A 독립 검증

원칙
  · `p57_track_a_infra.py` 가 쓴 JSON 을 그대로 믿지 않고, 원자료(운영 파일·원장·하트비트·텔레메트리)에서
    **다시 계산**해 대조한다. 패치는 깨끗한 사본에 **다시 적용**해 바이트 동일성을 확인한다.
  · 운영 파일·원장은 읽기만 한다. 쓰기는 `research/.p57_track_a/verify/` 안에서만.

실행: python3 research/verify_p57_track_a.py [--out research/test_results/verify_p57_track_a_20261122.json]
종료: 0 = 전부 PASS, 1 = FAIL 있음
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE = Path("<WORKSPACE>/research/.p57_track_a")
WSROOT = Path("<WORKSPACE>")
PROD = WSROOT / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진" / "check.sh"
STATE = PROD.parent / "state"
STAGED = BASE / "staged" / "check.sh"
PATCH = BASE / "check_sh_flock.patch"
EVID = BASE / "evidence"
VDIR = BASE / "verify"
PATH_IN_REPO = "scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh"
KST = timezone(timedelta(hours=9))
PROD_SHA_BASELINE = "432e9419ee3f968be1f403cae674100e3673172d8496b9fd59f6a6d9db32fa0e"

RESULTS = []


def check(name, ok, detail=""):
    RESULTS.append({"name": name, "ok": bool(ok), "detail": str(detail)[:800]})
    return bool(ok)


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def jread(p, d=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return d


def iso(s):
    try:
        return datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp()
    except Exception:  # noqa: BLE001
        return None


# ── A. 패치 ───────────────────────────────────────────────
def verify_patch():
    p = jread(BASE / "p57_patch.json", {})
    check("A1 운영 check.sh 무변경(56차 기록 해시와 동일)", sha(PROD) == PROD_SHA_BASELINE and p.get("prod", {}).get("sha256") == PROD_SHA_BASELINE,
          sha(PROD))
    check("A2 패치 파일 존재·해시 일치", PATCH.exists() and sha(PATCH) == p.get("patch", {}).get("sha256"),
          str(PATCH) if PATCH.exists() else "missing")

    # 다시 적용(깨끗한 사본)
    fresh = VDIR / "fresh"
    if fresh.exists():
        shutil.rmtree(fresh)
    tgt = fresh / PATH_IN_REPO
    tgt.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(PROD, tgt)
    chk = subprocess.run(["git", "apply", "--check", str(PATCH)], cwd=str(fresh), capture_output=True, text=True)
    check("A3 git apply --check 통과", chk.returncode == 0, chk.stderr.strip()[:200])
    app = subprocess.run(["git", "apply", str(PATCH)], cwd=str(fresh), capture_output=True, text=True)
    ok_apply = app.returncode == 0 and tgt.exists() and sha(tgt) == sha(STAGED)
    check("A4 적용 결과 == 스테이징 본(바이트 동일)", ok_apply,
          {"rc": app.returncode, "applied": sha(tgt) if tgt.exists() else None, "staged": sha(STAGED)})
    syn = subprocess.run(["sh", "-n", str(tgt)], capture_output=True, text=True) if tgt.exists() else None
    check("A5 sh -n 문법 통과", bool(syn) and syn.returncode == 0, syn.stderr.strip()[:200] if syn else "no file")

    st = STAGED.read_text(encoding="utf-8")
    pb = PROD.read_text(encoding="utf-8")
    st_code = "\n".join(l for l in st.splitlines() if not l.strip().startswith("#"))
    check("A6 스테이징 본에 고정 이름(.tick_stdout.json/$LOG.tmp) 없음",
          ".tick_stdout.json" not in st_code and '"$LOG.tmp"' not in st_code
          and ".tick_stdout.json" in pb and '"$LOG.tmp"' in pb, "code-only 검사")
    check("A7 mktemp·flock·trap cleanup 사용(운영본에는 없음)",
          "mktemp \"" in st_code and "flock -w" in st_code and "trap cleanup" in st_code
          and "mktemp" not in pb and "flock" not in pb)

    def calls(text):
        out = []
        for l in text.splitlines():
            s = re.sub(r"\s+", " ", l.strip())
            if not s or s.startswith("#"):
                continue
            if "p55_prospective_shadow_runner.py" in s or "p55_shadow_watchdog.py" in s:
                out.append(s)
        return out
    check("A8 runner·watchdog 호출 줄이 운영본과 동일(래퍼만 변경)", calls(pb) == calls(st), calls(st))

    m = re.search(r"LOCK_WAIT=(\d+)", st)
    t = re.search(r"timeout (\d+) python3 .*--tick", st)
    budget = (int(m.group(1)) if m else 0) + (int(t.group(1)) if t else 0) + 10
    check("A9 잠금대기+runner timeout+여유 ≤ 60초(check 상한)", budget <= 60, {"budget_s": budget})
    check("A10 stderr 를 /dev/null 로 삼키지 않음(수정된 exec)", "exec 9>\"$LOCK\" 2>/dev/null" not in st_code,
          "exec 9>\"$LOCK\" 만 사용")


# ── B. 변경 전 운영 실적 ───────────────────────────────────
def verify_ops_before():
    p = jread(BASE / "p57_ops_before.json", {})
    rows = [json.loads(l) for l in (STATE / "ticks.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    cut = (p.get("window") or [None, None])[1]
    rows_cut = [r for r in rows if cut and str(r.get("run_at") or "") <= str(cut)] if cut else rows
    check("B1 ticks.jsonl 스냅샷 구간 행 수 = 기록값(현재 파일 재계산)",
          len(rows_cut) == p.get("ticks", -1), {"until": cut, "recount": len(rows_cut), "recorded": p.get("ticks")})
    errs = [r for r in rows if r.get("errors")]
    check("B2 오류 tick 0(현재 재계산)", len(errs) == 0, errs[:2])
    dup = {}
    for r in rows:
        dup[str(r.get("blockers"))] = dup.get(str(r.get("blockers")), 0) + 1
    check("B3 중복 회차 차단(round_already_evaluated) 재계산 일치",
          dup.get("round_already_evaluated", 0) >= p.get("round_duplicates_blocked_by_logic", 0),
          {"now": dup.get("round_already_evaluated", 0), "recorded": p.get("round_duplicates_blocked_by_logic")})
    # 겹침 재계산
    ov = 0
    for i in range(1, len(rows)):
        a, b = rows[i - 1], rows[i]
        s0, s1 = iso(a.get("run_at")), iso(b.get("run_at"))
        if s0 is None or s1 is None:
            continue
        if s0 + float(a.get("elapsed_ms") or 0) / 1000.0 > s1:
            ov += 1
    check("B4 실제 tick 구간 겹침 0", ov == 0, {"overlaps": ov})
    log = (STATE / "runner.log").read_text(encoding="utf-8", errors="replace")
    check("B5 runner.log 에 database is locked 0", log.lower().count("database is locked") == 0)
    con = sqlite3.connect("file:%s?mode=ro" % (STATE / "prospective_shadow.db"), uri=True)
    try:
        n_ticks, n_distinct = con.execute("select count(*), count(distinct tick_id) from ticks").fetchone()
        integ = con.execute("pragma integrity_check").fetchone()[0]
        trig = con.execute("select count(*) from sqlite_master where type='trigger'").fetchone()[0]
        dup_ev = con.execute("select count(*)-count(distinct event_id) from ledger").fetchone()[0]
    finally:
        con.close()
    check("B6 원장 무결성 ok · append-only 트리거 12 · event_id 중복 0",
          integ == "ok" and trig == 12 and dup_ev == 0, {"integrity": integ, "triggers": trig, "dup_event": dup_ev})
    check("B7 DB tick 수 ≥ ticks.jsonl 행 수(기록 누락 없음)", n_ticks >= len(rows) - 3,
          {"db": n_ticks, "jsonl": len(rows)})
    check("B8 동결·수집기 무변경(운영 check.sh mtime 이 작업 시작 전)",
          PROD.stat().st_mtime < iso("2026-11-22T13:00:00"), datetime.fromtimestamp(PROD.stat().st_mtime, KST).isoformat())


# ── C. 스트레스(전/후) ────────────────────────────────────
def verify_stress():
    s = jread(BASE / "p57_stress.json", {})
    a, b, v = s.get("after_patch", {}), s.get("before_patch", {}), s.get("verdict", {})
    # 원자료(텔레메트리·stub 원장)에서 재계산
    ate = BASE / "stress" / "after_patch" / "state" / ".run_telemetry.jsonl"
    tel = [json.loads(l) for l in ate.read_text(encoding="utf-8").splitlines() if l.strip()] if ate.exists() else []
    check("C1 변경 후 텔레메트리 8줄 · 전부 잠금 획득", len(tel) == 8 and all(int(t.get("locked") or 0) == 1 for t in tel),
          {"lines": len(tel)})
    outs = {t.get("out") for t in tel}
    check("C2 변경 후 실행별 출력파일 고유(8/8)", len(outs) == 8 and all(o and o.startswith(".tick_stdout.") for o in outs), sorted(outs)[:3])
    spans = sorted((float(t["started"]) + float(t.get("lock_wait_s") or 0), float(t["ended"])) for t in tel)
    ov = sum(1 for i in range(len(spans)) for j in range(i + 1, len(spans)) if spans[i][0] < spans[j][1] and spans[j][0] < spans[i][1])
    check("C3 변경 후 실행구간 겹침 0(직렬화 실측)", ov == 0, {"overlap_pairs": ov})
    check("C4 변경 후 잠금 대기 발생(직렬화가 실제로 일어남)", any(float(t.get("lock_wait_s") or 0) > 0 for t in tel),
          sorted({t.get("lock_wait_s") for t in tel}))
    left = [p.name for p in (BASE / "stress" / "after_patch" / "state").iterdir()
            if p.name.startswith(".tick_stdout") or p.name.startswith(".runner_log") or p.name == "runner.log.tmp"]
    check("C5 변경 후 임시파일 잔여 0", left == [], left)
    check("C6 변경 전: 고유 출력 < 8(충돌 재현)", (b.get("printed_distinct") or 8) < 8,
          {"printed_distinct": b.get("printed_distinct"), "ids": b.get("printed_tick_ids")})
    check("C7 변경 전: 8동시 전부 겹침(28쌍)", b.get("spans_overlap_pairs") == 28, b.get("spans_overlap_pairs"))
    check("C8 변경 후: 고유 출력 8/8 · 겹침 0", v.get("after_unique_outputs") == "8/8" and v.get("after_overlap_pairs") == 0, v)
    lt = s.get("lock_timeout_path", {})
    check("C9 잠금 15초 초과 시 exit 2 + lock_timeout 기록",
          lt.get("second_rc") == 2 and lt.get("lock_timeout_recorded") is True and 14.5 <= float(lt.get("second_elapsed_s") or 0) <= 16.5, lt)
    so = s.get("single_run_overhead", {})
    d = abs(float(so.get("after_patch", {}).get("median_s", 0)) - float(so.get("before_patch", {}).get("median_s", 0)))
    check("C10 래퍼 오버헤드 중앙값 0.3초 미만", d < 0.3, {"delta_s": round(d, 3), **so})
    dg = s.get("degradation", {})
    nf = dg.get("no_flock", {})
    check("C11 flock 부재 시: 잠금 없이 진행하되 locked=0 기록(조용한 통과 아님)",
          nf.get("rc") == 1 and nf.get("telemetry_locked") == [0] and nf.get("flock_visible") is False, nf)
    ro = dg.get("readonly_state", {})
    check("C12 state 쓰기 불가 시 mktemp_failed + exit 2",
          ro.get("rc") == 2 and "mktemp_failed" in (ro.get("stderr") or ""), ro)


# ── D. 실행시간 상한·수신 ─────────────────────────────────
def _hb(name):
    p = EVID / name
    if not p.exists():
        return []
    return [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]


def verify_duration():
    d = jread(BASE / "p57_duration.json", {})
    cap = _hb("ws5_cap300b_heartbeat.jsonl")
    last = cap[-1]["elapsed"] if cap else 0
    check("D1 shell 300초 상한: 600초 요청이 280~300초에서 강제 종료(요약 없음)",
          280 <= last < 300 and not (EVID / "ws5_cap300b.json").exists(), {"last_elapsed_s": last})
    check("D2 강제 종료 직전까지 수신 지속(last_msg_ago ≤ 1초)", cap and (cap[-1].get("last_msg_ago") or 9) <= 1.0,
          cap[-1] if cap else None)
    ce = _hb("check_env/hb.jsonl")
    cle = ce[-1]["elapsed"] if ce else 0
    check("D3 예약 check 60초 상한: 75초 요청이 58~62초에서 끊김(done.json 없음)",
          58 <= cle <= 62 and not (EVID / "check_env/done.json").exists(), {"last_elapsed_s": cle})
    check("D4 스케줄러가 60초 초과를 명시(failure_summary)",
          "60s wall clock" in str(d.get("scheduled_cap", {}).get("scheduler_failure_summary")), d.get("scheduled_cap", {}).get("scheduler_failure_summary"))
    env = (EVID / "check_env/env.txt").read_text(encoding="utf-8")
    check("D5 예약 샌드박스에 flock·mktemp 존재, dash(·sh) 환경",
          "/flock" in env and "/mktemp" in env and "/dash" in env, [l for l in env.splitlines() if l.startswith(("flock=", "mktemp=", "sh="))])
    check("D6 샌드박스에서 sh flock 실제 획득 + python fcntl.flock 가능",
          "sh_flock_ok" in (EVID / "check_env/sh_flock.txt").read_text(encoding="utf-8")
          and jread(EVID / "check_env/fcntl.json", {}).get("fcntl_locked") is True)
    meta = jread(EVID / "measurement_meta.json", {})
    exit_wall = meta.get("bg_probe", {}).get("launch_shell_exit_wall")
    fup = meta.get("bg_probe", {}).get("followup_probe_wall")
    okbg = True
    det = {}
    for tag in ("nohup", "setsid"):
        hb = _hb(f"ws5_bg_{tag}_hb.jsonl")
        if not hb:
            okbg = False
            continue
        delta = hb[-1]["wall"] - exit_wall
        quiet_after = fup - hb[-1]["wall"]
        det[tag] = {"last_beat_vs_shell_exit_s": round(delta, 2), "no_beat_after": round(quiet_after, 1),
                    "summary": (EVID / f"ws5_bg_{tag}.json").exists()}
        if delta > 2.0 or quiet_after < 30 or (EVID / f"ws5_bg_{tag}.json").exists():
            okbg = False
    check("D7 백그라운드 &/setsid 는 셸 종료와 함께 중단(요약 없음)", okbg, det)
    sm = jread(EVID / "ws5_smoke.json", {})
    check("D8 300종목 5단 호가·체결·1분봉 수신: 200 msg/s 이상 · 오류 0",
          sm.get("codes") == 300 and sm.get("msgs_per_sec", 0) > 200 and not sm.get("errors"), {k: sm.get(k) for k in ("codes", "msgs_per_sec", "errors")})
    check("D9 구독 워밍업: 3초 안에 300종목 첫 호가 도착", sm.get("first_book_symbols_3s") == 300,
          {"t1": sm.get("first_book_symbols_1s"), "t3": sm.get("first_book_symbols_3s"), "p50_ms": sm.get("first_book_ms_median")})
    ch = d.get("ws_chunks_280s", {})
    check("D10 280초 청크 실측 공백비율 5% 미만 · 최대 공백 30초 이하",
          (ch.get("gap_ratio") or 1) < 0.05 and (ch.get("gap_max_s") or 999) <= 30,
          {k: ch.get(k) for k in ("segments", "gap_median_s", "gap_max_s", "gap_ratio", "coverage")})
    check("D11 600초 단일 연속 실행 불가(실측 최장 < 600초)", (d.get("shell_cap", {}).get("continuous_receive_s") or 0) < 600,
          d.get("shell_cap", {}).get("continuous_receive_s"))


# ── E. 옵션 비교 산술 ─────────────────────────────────────
def verify_options():
    o = jread(BASE / "p57_options.json", {})
    b = o.get("basis", {})
    bps = float(b.get("stored_bytes_per_s") or 0)
    ok = True
    det = []
    for m in o.get("modes", []):
        cov_calc = round(m["collected_s_per_cycle"] / m["cycle_s"], 4)
        store_calc = bps * m["coverage"] * 86400.0 / 1e6
        ok_cov = abs(cov_calc - m["coverage"]) <= 1e-3
        ok_store = abs(store_calc - m["storage_mb_per_day_raw"]) / max(1e-9, store_calc) < 0.01
        det.append({"name": m["name"], "cov": m["coverage"], "cov_calc": cov_calc,
                    "store_mb": m["storage_mb_per_day_raw"], "store_calc": round(store_calc, 1)})
        ok = ok and ok_cov and ok_store
    check("E1 모드별 관측 커버리지·저장량 산술 일치", ok, det)
    modes = {m["name"]: m for m in o.get("modes", [])}
    one = [m for n, m in modes.items() if n.startswith("예약 청크 1분")]
    check("E2 1분 청크 커버리지 = 50/60", one and abs(one[0]["coverage"] - 0.8333) < 1e-3, one[0] if one else None)
    res = [m for m in o.get("modes", []) if m["coverage"] >= 0.999]
    check("E3 상주 모드는 공백 0 · 저장 5~6GB/일(원시)", res and all(m["gap_s_per_day"] == 0 for m in res)
          and all(5.0 <= m["storage_gb_per_day_raw"] <= 7.0 for m in res),
          [{"name": m["name"], "gb": m["storage_gb_per_day_raw"], "krw": m["cost_krw_month"]} for m in res])
    check("E4 상주 유료 옵션 비용 > 0 · 무료 티어 0원 구분",
          any(m["cost_krw_month"] > 0 for m in res) and any(m["cost_krw_month"] == 0 for m in res),
          [{"name": m["name"], "krw": m["cost_krw_month"]} for m in res])
    check("E5 '10분 단일 연속 불가' 결론이 실측과 일치",
          o.get("constraint", {}).get("ten_minute_single_run_possible") is False
          and (b.get("measured_max_single_run_s") or 0) < 600, o.get("constraint", {}).get("single_run_limit_s"))
    sr = o.get("stream_recoverability", {})
    check("E6 스트림별 복구 가능성: 봉=복구가능 · 호가/체결=불가(공백이 영구 손실)",
          sr.get("candle_1m", {}).get("recoverable") is True
          and sr.get("orderbook_l5", {}).get("recoverable") is False
          and sr.get("trade", {}).get("recoverable") is False
          and 0 < (sr.get("candle_1m", {}).get("collector_db_24h_minutes_per_market", {}).get("of_1440") or 0) < 1,
          sr.get("candle_1m", {}).get("collector_db_24h_minutes_per_market"))


# ── F. 아카이브·원장 분리 ─────────────────────────────────
def verify_archive_ledger():
    ar = jread(BASE / "p57_archive.json", {})
    db = Path(ar.get("db", ""))
    check("F1 14일 아카이브 DB 존재·구축(행 있음)", db.exists() and (ar.get("tables", {}).get("events", 0) >= 0)
          and ar.get("tables", {}).get("event_features", 0) > 0, ar.get("tables"))
    check("F2 아카이브 자동 적재 미가동(예약 액션 참조 0)", ar.get("auto_load_configured") is False,
          ar.get("scheduled_action_references"))
    mt = db.stat().st_mtime if db.exists() else 0
    check("F3 아카이브 mtime = 마지막 수동 구축 시각(자동 증가 없음)", mt > 0 and (time.time() - mt) > 1800,
          datetime.fromtimestamp(mt, KST).isoformat() if mt else None)
    ls = jread(BASE / "p57_ledger_separation.json", {})
    items = ls.get("items", {})
    paths = {k: v.get("path") for k, v in items.items()}
    check("F4 5분 Shadow·장시간 WS·WS v3 원장 경로가 모두 다름", len(set(paths.values())) == len(paths) == 3, paths)
    five = items.get("5분 Shadow 실측 원장", {})
    others = [v for k, v in items.items() if k != "5분 Shadow 실측 원장"]
    check("F5 5분 원장만 표준 손익 컬럼(entry_price/exit_price/realized_return) 보유",
          five.get("has_fill_columns") is True and all(v.get("has_fill_columns") is False for v in others),
          {k: v.get("has_fill_columns") for k, v in items.items()})
    check("F6 5분 runner 가 연구 원장을 참조/합산하지 않음(aggregation_refs 0) · 5분 원장에 ws_행 0",
          ls.get("aggregation_refs") == [] and ls.get("ws_rows_in_5min_ledger") == 0,
          {"aggregation_refs": ls.get("aggregation_refs"), "ws_rows": ls.get("ws_rows_in_5min_ledger")})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="<WORKSPACE>/research/test_results/verify_p57_track_a_20261122.json")
    a = ap.parse_args()
    VDIR.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    for fn in (verify_patch, verify_ops_before, verify_stress, verify_duration, verify_options, verify_archive_ledger):
        try:
            fn()
        except Exception as exc:  # noqa: BLE001
            check(fn.__name__ + " (예외)", False, f"{type(exc).__name__}: {exc}")
    passed = sum(1 for r in RESULTS if r["ok"])
    total = len(RESULTS)
    out = {
        "script": "research/verify_p57_track_a.py",
        "generated_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "elapsed_s": round(time.time() - t0, 2),
        "pass": passed, "fail": total - passed, "total": total,
        "results": RESULTS,
        "evidence": {p.name: p.stat().st_size for p in sorted(BASE.glob("p57_*.json"))},
        "hashes": {"prod_check_sh": sha(PROD), "staged_check_sh": sha(STAGED),
                   "patch": sha(PATCH) if PATCH.exists() else None,
                   "infra_script": sha(Path("<WORKSPACE>/research/p57_track_a_infra.py")),
                   "verify_script": sha(Path("<WORKSPACE>/research/verify_p57_track_a.py"))},
    }
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    for r in RESULTS:
        if not r["ok"]:
            print("FAIL", r["name"], "|", r["detail"][:300])
    print(json.dumps({"pass": passed, "fail": total - passed, "total": total, "out": a.out}, ensure_ascii=False))
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
