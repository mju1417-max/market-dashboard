#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p68_track_a_ops.py — 제68차 트랙A Ⅶ(P1-D): 운영 감시·90분 정지·복제본·자가발전 정체 분석.

① 예약 실행·하트비트 실측: 액션별 실행 간격·공백·소요·상태(rc) — 90분 동시 정지 구간 확정
② 자원/실행시간: 회차 소요 분포, timeout(rc=124)·budget_stop 구분
③ 플랫폼 실행 한도 확인 가능 여부: 접근 가능한 증거와 추정의 경계
④ 수집 공백 백필 여부: 정지 구간의 1분봉 분포(UP/KR/US)
⑤ GEN3 실행률 vs 실제 스캔률: 상태 파일 표본(run_count·scanned/universe·seed_ok)
⑥ DB 복제본 갱신 실패 감지: replica_sync.log 성공/실패/스킵, manifest vs 파일, 경보 유무
⑦ 자가발전 단계 정체 감지: rotation_runs·prod_runs 시장별 시간당 진행
⑧ p66 healthcheck 15항목·54판정 재실행 + 시스템 전면 정지 시 독립 확인 방법 필요성·비용
⑨ 중복 알림 억제 규칙(등록 없음)

경계: 모든 파일 읽기 전용. healthcheck 출력만 `research/.p68_track_a/` 에 쓴다.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import statistics
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
WORK = RESEARCH / ".p68_track_a"
KST = timezone(timedelta(hours=9))
SA = WS / "scheduled-actions"
PROD = next(SA.glob("*자가발전-패턴-연구*")) / "state" / "knowledge.db"
GEN3 = next(SA.glob("*업비트-전진검증*")) / "state" / "forward_trades_gen3.json"


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


HF_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) KST\t([^\t]*)\t(\d+)s")


def parse_heartbeats() -> dict:
    out = {}
    for d in sorted(SA.iterdir()):
        log = d / "state" / "check_heartbeat.log"
        rows = []
        if log.exists():
            for line in log.read_text(encoding="utf-8", errors="ignore").splitlines():
                m = HF_RE.match(line)
                if m:
                    try:
                        ts = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
                    except ValueError:
                        continue
                    rows.append(dict(at=ts, status=m.group(2).strip(), sec=int(m.group(3)),
                                     line=line[:300]))
        if d.name.startswith("🔬-p1-p2"):
            rl = d / "state" / "runner.log"
            if rl.exists():
                for line in rl.read_text(encoding="utf-8", errors="ignore").splitlines():
                    m2 = re.match(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}).*shadow-tick rc=(-?\d+) elapsed=(\d+)s", line)
                    if m2:
                        try:
                            ts = datetime.strptime(m2.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
                        except ValueError:
                            continue
                        rows.append(dict(at=ts, status="rc=%s" % m2.group(2), sec=int(m2.group(3)),
                                         line=line[:300]))
        if rows:
            rows.sort(key=lambda r: r["at"])
            out[d.name] = rows
    return out


def gaps(hb: dict, start: datetime, end: datetime, min_gap_min=20) -> dict:
    out = {}
    for name, rows in hb.items():
        rs = [r for r in rows if start <= r["at"] <= end]
        gs = []
        for a, b in zip(rs, rs[1:]):
            g = (b["at"] - a["at"]).total_seconds() / 60.0
            if g >= min_gap_min:
                gs.append(dict(frm=a["at"].isoformat(timespec="seconds"),
                               to=b["at"].isoformat(timespec="seconds"), gap_min=round(g, 1)))
        secs = [r["sec"] for r in rs]
        out[name] = dict(runs=len(rs), first=(rs[0]["at"].isoformat(timespec="seconds") if rs else None),
                         last=(rs[-1]["at"].isoformat(timespec="seconds") if rs else None),
                         gaps=gs, sec=dict(n=len(secs), p50=statistics.median(secs) if secs else None,
                                           max=max(secs) if secs else None,
                                           sum=sum(secs) if secs else 0),
                         status_mix={k: sum(1 for r in rs if r["status"].startswith(k))
                                     for k in sorted({r["status"].split()[0] for r in rs})})
    return out


def simultaneous_stall(hb: dict, start: datetime, end: datetime, step_min=5, need=5) -> dict:
    """5분 격자에서 'need 개 이상 액션이 동시에 실행 기록이 없는' 구간을 찾는다.

    액션마다 정상 주기가 다르므로(5분/30분) **자기 주기의 2.5배**를 침묵 허용치로 쓴다.
    """
    tol = {}
    for name, rows in hb.items():
        gaps_ = [(b["at"] - a["at"]).total_seconds() / 60.0 for a, b in zip(rows, rows[1:])]
        med = statistics.median(gaps_) if gaps_ else step_min
        tol[name] = max(2.5 * med, 15.0)
    grid = []
    t = start
    while t <= end:
        silent = []
        for name, rows in hb.items():
            if not any(abs((r["at"] - t).total_seconds()) <= tol[name] * 60 for r in rows):
                silent.append(name)
        grid.append(dict(at=t.isoformat(timespec="seconds"), silent=sorted(silent), n_silent=len(silent)))
        t += timedelta(minutes=step_min)
    runs = []
    cur = None
    for g in grid:
        if g["n_silent"] >= need:
            if cur is None:
                cur = dict(frm=g["at"], to=g["at"], actions=set(g["silent"]), max_silent=g["n_silent"])
            else:
                cur["to"] = g["at"]
                cur["actions"] |= set(g["silent"])
                cur["max_silent"] = max(cur["max_silent"], g["n_silent"])
        elif cur is not None:
            cur["actions"] = sorted(cur["actions"])
            cur["duration_min"] = round((datetime.fromisoformat(cur["to"]) -
                                         datetime.fromisoformat(cur["frm"])).total_seconds() / 60 + step_min, 1)
            runs.append(cur)
            cur = None
    if cur is not None:
        cur["actions"] = sorted(cur["actions"])
        cur["duration_min"] = round((datetime.fromisoformat(cur["to"]) -
                                     datetime.fromisoformat(cur["frm"])).total_seconds() / 60 + step_min, 1)
        runs.append(cur)
    runs.sort(key=lambda r: -r["duration_min"])
    return dict(grid=len(grid), tolerance_min={k: round(v, 1) for k, v in tol.items()}, stalls=runs[:10],
                longest=(runs[0] if runs else None),
                actions_total=len(hb))


def collector_gap() -> dict:
    """정지 구간(02:30~04:00 KST)의 1분봉 분포 — 백필이 되었는지. 시장 세션도 함께 본다."""
    out = {}
    win_start = datetime(2026, 11, 23, 2, 0, tzinfo=KST)
    win_end = datetime(2026, 11, 23, 5, 0, tzinfo=KST)
    for label, db, ts_text, session in (
            ("UP", next(SA.glob("*업비트-모의투자*")) / "state" / "upbit_1m.db", True, "24h"),
            ("KR", next(SA.glob("*한국주식-패턴-분석*")) / "state" / "kr_1m.db", False, "09:00-15:30 KST"),
            ("US", next(SA.glob("*미국주식-패턴-분석*")) / "state" / "us_1m.db", False, "23:30-06:00 KST")):
        if not db.exists():
            out[label] = dict(exists=False)
            continue
        c = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=10)
        try:
            if ts_text:
                lo, hi = win_start.strftime("%Y-%m-%dT%H:%M:%S"), win_end.strftime("%Y-%m-%dT%H:%M:%S")
                col, sym = "ts_kst", "market"
            else:
                lo = win_start.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                hi = win_end.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                col, sym = "ts_utc", "symbol"
            rows = c.execute("select substr(%s,1,16) as m, count(*), count(distinct %s) from candles_1m"
                             " where %s >= ? and %s < ? group by m order by m" % (col, sym, col, col),
                             (lo, hi)).fetchall()
        finally:
            c.close()
        pts = {}
        for m, n, ns in rows:
            if ts_text:
                kst = m
            else:
                try:
                    kst = (datetime.strptime(m, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
                           .astimezone(KST).strftime("%Y-%m-%dT%H:%M"))
                except ValueError:
                    continue
            pts[kst] = dict(bars=n, symbols=ns)
        win = {}
        for a, b in (("02:00", "02:30"), ("02:30", "04:00"), ("04:00", "04:30")):
            keys = [k for k in pts if a <= k[11:] < b]
            win["%s-%s" % (a, b)] = dict(minutes=len(keys), bars=sum(pts[k]["bars"] for k in keys),
                                         median_symbols=(statistics.median([pts[k]["symbols"] for k in keys])
                                                         if keys else 0))
        out[label] = dict(exists=True, session=session, window=win,
                          backfilled=(win["02:30-04:00"]["minutes"] >= 85))
    return out


def gen3_rate() -> dict:
    d = json.loads(GEN3.read_text(encoding="utf-8"))
    ls = d.get("last_scan") or {}
    hist = []
    p = RESEARCH / ".p67_track_a" / "live_samples.jsonl"
    if p.exists():
        hist = [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()]
    mine = WORK / "gen3_samples.jsonl"
    samples = list(hist)
    if mine.exists():
        samples += [json.loads(x) for x in mine.read_text(encoding="utf-8").splitlines() if x.strip()]
    return dict(now=dict(run_count=d.get("run_count"), last_run_at=d.get("last_run_at"),
                         last_scan=ls, day_seed=d.get("day_seed"),
                         seed_ok=(ls.get("day_seed") or {}).get("ok"),
                         universe=ls.get("universe"), scanned=ls.get("scanned"),
                         scan_rate=(round(ls.get("scanned") / ls.get("universe"), 3)
                                    if ls.get("universe") else None)),
                samples=samples,
                samples_n=len(samples),
                seed_ok_rate=(round(sum(1 for s in samples if s.get("seed_ok")) / len(samples), 3)
                              if samples else None),
                scan_rates=[(s.get("scanned"), s.get("universe")) for s in samples])


def replica_health() -> dict:
    state = next(SA.glob("*업비트-모의투자*")) / "state"
    log = state / "replica_sync.log"
    man_p = state / "upbit_1m.db.replica.json"
    rep = state / "upbit_1m.replica.db"
    man = json.loads(man_p.read_text(encoding="utf-8"))
    per_hour = defaultdict(lambda: dict(ok=0, nojson=0, skip=0, other=0, secs=[]))
    rows = []
    for line in log.read_text(encoding="utf-8", errors="ignore").splitlines():
        if not line.strip():
            continue
        day = line[:10]
        rows.append(line)
        m = re.match(r"^(\d{4}-\d{2}-\d{2} (\d{2}))", line)
        if not m:
            continue
        h = m.group(2)
        if "no-json" in line:
            per_hour[h]["nojson"] += 1
        elif "replica_skip" in line:
            per_hour[h]["skip"] += 1
        elif "status=ok" in line:
            per_hour[h]["ok"] += 1
            mm = re.search(r"sec=([0-9.]+)", line)
            if mm:
                per_hour[h]["secs"].append(float(mm.group(1)))
        else:
            per_hour[h]["other"] += 1
    today = [r for r in rows if r.startswith("2026-11-23")]
    try:
        gen = datetime.fromisoformat(man["generated_at"])
        man_age_min = round((datetime.now(KST) - gen).total_seconds() / 60.0, 1)
    except Exception:
        man_age_min = None
    return dict(manifest=dict(generated_at=man.get("generated_at"), status=man.get("status"),
                              watermark_utc=(man.get("watermark") or {}).get("max_ts"),
                              cutoff_verdict=(man.get("cutoff") or {}).get("verdict"),
                              gate=(man.get("cutoff_gate") or {}).get("state")),
                manifest_age_min=man_age_min,
                replica_file=dict(bytes=(rep.stat().st_size if rep.exists() else None),
                                  mtime=(datetime.fromtimestamp(rep.stat().st_mtime, KST).isoformat(timespec="seconds")
                                         if rep.exists() else None)),
                size_matches_manifest=(rep.exists() and man.get("replica", {}).get("bytes") == rep.stat().st_size),
                per_hour={k: dict(ok=v["ok"], nojson=v["nojson"], skip=v["skip"], other=v["other"],
                                  sec_p50=(statistics.median(v["secs"]) if v["secs"] else None),
                                  sec_max=(max(v["secs"]) if v["secs"] else None))
                          for k, v in sorted(per_hour.items())},
                today_tail=today[-6:],
                today_counts=dict(ok=sum(1 for r in today if "status=ok" in r),
                                  nojson=sum(1 for r in today if "no-json" in r),
                                  skip=sum(1 for r in today if "replica_skip" in r)),
                alert_exists=False,
                note=("replica_sync 상태는 로그·manifest 로만 남고 경보가 없다. manifest 가 ok 로 남은 채 "
                      "파일 크기가 달라지면(게시 중 중단) 소비자는 size_mismatch 로 거부하고, 대체 경로가 "
                      "없으면 immutable 폴백(현행)으로 떨어진다."))


def selfdev_progress(hours: int = 12) -> dict:
    c = sqlite3.connect("file:%s?mode=ro" % PROD, uri=True, timeout=10)
    out = {}
    try:
        since = (datetime.now(KST) - timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S")
        for m in ("UP", "KR", "US"):
            rot = c.execute("select started_at, status, tested, passed, sec, run_status from rotation_runs"
                            " where market=? and started_at>=? order by started_at", (m, since)).fetchall()
            prod = c.execute("select stage, count(*), max(at) from prod_runs where market=? and at>=?"
                             " group by stage", (m, since)).fetchall()
            gen = c.execute("select gen, created_at, n_trials, n_passed, n_frozen from research_generations"
                            " where market=? order by gen desc limit 1", (m,)).fetchone()
            reg = c.execute("select status, count(*) from strategy_registry where market=? group by status",
                            (m,)).fetchall()
            out[m] = dict(rotations=len(rot), no_new_data=sum(1 for r in rot if r[1] == "no_new_data"),
                          completed=sum(1 for r in rot if r[1] == "completed"),
                          budget_stop=sum(1 for r in rot if r[1] in ("budget_stop", "partial")),
                          tested_total=sum(int(r[2] or 0) for r in rot),
                          passed_total=sum(int(r[3] or 0) for r in rot),
                          sec=(round(statistics.mean([r[4] for r in rot if r[4] is not None]), 1) if rot else None),
                          last_rotation=(rot[-1][0] if rot else None),
                          prod_stages={r[0]: dict(n=r[1], last=r[2]) for r in prod},
                          latest_generation=(dict(gen=gen[0], at=gen[1], trials=gen[2], passed=gen[3],
                                                  frozen=gen[4]) if gen else None),
                          registry={r[0]: r[1] for r in reg},
                          prod_signals=c.execute("select count(*), sum(capture_class='prospective_early_capture'),"
                                                 " sum(lab is not null) from prod_signals where market=?",
                                                 (m,)).fetchone())
    finally:
        c.close()
    return out


def healthcheck() -> dict:
    out_p = WORK / "healthcheck.json"
    t0 = datetime.now()
    p = subprocess.run([sys.executable, str(RESEARCH / "p66_track_a_healthcheck.py"),
                        "--json", str(out_p), "--quiet"], capture_output=True, text=True, timeout=180)
    data = {}
    if out_p.exists():
        data = json.loads(out_p.read_text(encoding="utf-8"))
    counts = data.get("counts") or {}
    return dict(rc=p.returncode, sec=round((datetime.now() - t0).total_seconds(), 1),
                counts=counts, verdict=data.get("verdict"), elapsed_s=data.get("elapsed_s"),
                n_items=(sum(counts.values()) if counts else None),
                items=[dict(id=i.get("id"), title=i.get("title"), market=i.get("market"),
                            status=i.get("status"), value=i.get("value"),
                            threshold=i.get("threshold"), evidence=i.get("evidence"))
                       for i in (data.get("items") or [])],
                stderr=(p.stderr or "")[-300:])


def independent_check_plan() -> dict:
    return dict(
        problem=("시스템 전체가 멈추면 감시 액션도 같이 멈춘다 — 11-23 02:30~04:00 8개 액션이 동시에 "
                 "기록을 멈췄고, 그 구간에는 아무 경보도 나가지 않았다."),
        options=[
            dict(id="A", name="외부 저비용 HTTP 감시(무료 cron 서비스) → 대시보드 JSON 신선도", cost="0원/월, 계정 1개",
                 fresh_if="status.json generated_at > 10분", limits="외부 서비스 등록 필요(승인 대상), 값은 공개 가능한 상태만",
                 verdict="가장 확실. 단 외부 등록은 승인 필요."),
            dict(id="B", name="플랫폼 밖 프로세스(다른 기기·서버)에서 대시보드 폴링", cost="0원(기존 기기), 전원 유지",
                 fresh_if="동일", limits="기기 가동 보장 없음", verdict="대안. 사용자 기기 의존."),
            dict(id="C", name="텔레그램 봇 자체 heart beat 를 사용자가 수신", cost="0원",
                 fresh_if="06:00 브리핑·30분 보고가 오지 않으면 사람이 인지", limits="사람이 알아채야 함",
                 verdict="이미 존재하는 최후 수단. 자동 판정 아님."),
            dict(id="D", name="감시 액션의 오프셋을 다른 슬롯으로 분산", cost="0원",
                 fresh_if="동시 정지 시 일부만 영향", limits="플랫폼 전체 정지는 못 막음",
                 verdict="부분 완화. 근본 해결 아님."),
        ],
        recommendation=("A(외부 신선도 감시)를 1순위로 제안하되 등록은 승인 후. 그 전까지는 C(텔레그램 "
                        "부재 감지)를 사람이 쓰는 규칙으로 두고, 내부 healthcheck 는 정지 후 복구 시 "
                        "'공백 길이'를 1회 보고하게 한다."),
        dedup_rules=dict(
            key="(항목ID, 상태, 원인지문)",
            suppress="같은 키 60분 1회. WARN 은 일일 요약에만.",
            escalate="DEGRADED 지속 3회 → 1회 승격 알림",
            recover="직전 DEGRADED 항목이 PASS 2회 연속 → '복구' 1회 후 억제 해제",
            quiet_hours="없음(장애는 즉시). 단 동일 원인 반복은 위 규칙으로 억제",
            storage="state/last_alert.json (fingerprint·at·count)",
        ),
    )


def main() -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    res = dict(run_at=now_iso(), task="제68차 트랙A Ⅶ(P1-D)")
    hb = parse_heartbeats()
    res["actions"] = sorted(hb.keys())
    start = datetime(2026, 11, 22, 0, 0, tzinfo=KST)
    end = datetime.now(KST)
    res["window"] = [start.isoformat(), end.isoformat()]
    res["gaps_22h"] = gaps(hb, datetime(2026, 11, 22, 0, 0, tzinfo=KST), end, min_gap_min=20)
    stall_start = datetime(2026, 11, 23, 1, 0, tzinfo=KST)
    stall_end = datetime(2026, 11, 23, 5, 0, tzinfo=KST)
    res["stall_scan"] = simultaneous_stall(hb, stall_start, stall_end, step_min=5, need=5)
    res["stall_window_gaps"] = gaps(hb, stall_start, stall_end, min_gap_min=20)
    print("[1/6] 수집 공백 백필…", flush=True)
    res["collector_gap"] = collector_gap()
    print("[2/6] GEN3 실행률/스캔률…", flush=True)
    res["gen3"] = gen3_rate()
    print("[3/6] 복제본 상태…", flush=True)
    res["replica"] = replica_health()
    print("[4/6] 자가발전 진행…", flush=True)
    res["selfdev"] = selfdev_progress()
    print("[5/6] healthcheck 54판정…", flush=True)
    res["healthcheck"] = healthcheck()
    print("[6/6] 독립 확인 방법…", flush=True)
    res["independent_check"] = independent_check_plan()
    (WORK / "ops_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str),
                                           encoding="utf-8")
    print(json.dumps(dict(actions=len(res["actions"]), longest=res["stall_scan"]["longest"],
                          replica_today=res["replica"]["today_counts"],
                          gen3=res["gen3"]["now"], hc=dict(rc=res["healthcheck"]["rc"],
                                                           counts=res["healthcheck"]["counts"])),
                     ensure_ascii=False, indent=1, default=str)[:3000])
    print("wrote", WORK / "ops_results.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
