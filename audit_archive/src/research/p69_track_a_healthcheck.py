#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_a_healthcheck.py — 제69차 트랙A 5항: 건강점검 **부하·분리 검증**.

제68차 건강점검은 최대 127초가 걸렸다(대용량 I/O 와 겹친 구간). 5분 주기 감시가 수집·분석을
방해할 수 있으므로 **경량 상태 확인(수 초 이내)** 과 **정밀 건강점검** 을 분리하고 실측한다.

모드
  --light      파일만 읽는 경량 확인(하트비트·GEN3 마지막 스캔·복제본 manifest·대시보드·자가발전)
  --precise    경량 + 기존 15항목 정밀 점검(`p66_track_a_healthcheck.py` 위임) 병합 판정
  --bench N    경량/정밀 실행시간 p50·p95·p99 (평시 / 고부하) + 감시 중 수집기·GEN3 지연 영향
  --alerts     장애 알림·중복 억제(60분)·승격(3회)·복구(2회 PASS) 상태기계 검증
  --independent 독립 외부 감시: 공개 대시보드 JSON(HTTP) 만으로 90분 정지 판정 가능한지 실측

경계: 읽기 전용. 예약 등록·외부 알림 발송 없음(알림은 로컬 outbox 에만 기록).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import signal
import sqlite3
import statistics
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
WORK = R / ".p69_track_a" / "hc"
KST = timezone(timedelta(hours=9))
ACTIONS = {
    "up_collect": "📈-업비트-모의투자-분석",
    "up_forward": "📊-업비트-전진검증-채점",
    "kr": "🇰🇷-한국주식-패턴-분석",
    "us": "🇺🇸-미국주식-패턴-분석",
    "selfdev": "🔬-자가발전-패턴-연구",
    "up_shadow": "🔬-up-shadow-수신정렬-연구",
    "p1p2": "🔬-p1-p2-독립-shadow-전진",
}
GEN3 = (WS / "scheduled-actions" / ACTIONS["up_forward"] / "state" / "forward_trades_gen3.json")
REPLICA_MANIFEST = (WS / "scheduled-actions" / ACTIONS["up_collect"] / "state" / "upbit_1m.db.replica.json")
DASH_LOCAL = R / "dashboard-repo" / "data" / "status.json"
DASH_URL = "https://mju1417-max.github.io/market-dashboard/data/status.json"
HB_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) KST\t(.*)$")


def now():
    return datetime.now(KST)


def iso(dt):
    return dt.astimezone(KST).isoformat(timespec="seconds")


def _parse(ts):
    try:
        d = datetime.fromisoformat(str(ts))
        return d if d.tzinfo else d.replace(tzinfo=KST)
    except Exception:  # noqa: BLE001
        return None


def _age_min(ts):
    d = _parse(ts)
    return None if d is None else (now() - d).total_seconds() / 60.0


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def hb_last(key):
    """하트비트 로그의 마지막 줄만 읽는다(전체 파일 파싱 금지 — 경량의 핵심)."""
    p = WS / "scheduled-actions" / ACTIONS[key] / "state" / "check_heartbeat.log"
    try:
        with open(p, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - 4096))
            tail = f.read().decode("utf-8", "replace")
        for line in reversed(tail.strip().split("\n")):
            m = HB_RE.match(line)
            if m:
                return datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST), m.group(2)
    except Exception:  # noqa: BLE001
        pass
    # 하트비트가 없는 액션은 state 디렉터리 mtime 으로 대체
    d = WS / "scheduled-actions" / ACTIONS[key] / "state"
    try:
        return datetime.fromtimestamp(d.stat().st_mtime, KST), "state_mtime"
    except Exception:  # noqa: BLE001
        return None, None


PRECISE_TIMEOUT_S = 150.0   # 정밀 점검이 이 시간을 넘으면 회차를 버린다(감시가 스스로 멈추지 않게)
LIGHT_RULES = dict(hb_age_min_warn=12.0, hb_age_min_degraded=25.0,
                   gen3_age_min_warn=6.0, gen3_age_min_degraded=15.0,
                   replica_age_min_warn=12.0, replica_age_min_degraded=25.0,
                   dash_age_min_warn=15.0, dash_age_min_degraded=30.0)


def light_check() -> dict:
    """수 초 이내: 파일 tail·mtime·작은 JSON 만 읽는다(DB 쿼리 0건)."""
    t0 = time.monotonic()
    t = now()
    items = []

    def add(i, s, v, e):
        items.append(dict(id=i, status=s, value=v, evidence=e))

    for key in ACTIONS:
        last, state = hb_last(key)
        if last is None:
            add("L01", "DEGRADED", None, "%s: 하트비트 없음" % ACTIONS[key])
            continue
        age = (t - last).total_seconds() / 60.0
        s = ("DEGRADED" if age > LIGHT_RULES["hb_age_min_degraded"]
             else "WARN" if age > LIGHT_RULES["hb_age_min_warn"] else "PASS")
        add("L01", s, round(age, 1), "%s last=%.1f분 (%s)" % (ACTIONS[key], age, str(state)[:40]))

    g = jload(GEN3, {}) or {}
    ls = g.get("last_scan") or {}
    seed = ls.get("day_seed") or {}
    age = _age_min(g.get("last_run_at"))
    if age is None:
        add("L02", "DEGRADED", None, "GEN3 last_run_at 없음")
    else:
        s = ("DEGRADED" if age > LIGHT_RULES["gen3_age_min_degraded"]
             else "WARN" if age > LIGHT_RULES["gen3_age_min_warn"] else "PASS")
        if not seed.get("ok"):
            s = "DEGRADED"
        add("L02", s, round(age, 1), "GEN3 run=%s age=%.1f분 seed_ok=%s universe=%s scanned=%s"
            % (g.get("run_count"), age, seed.get("ok"), ls.get("universe"), ls.get("scanned")))
        if ls.get("universe"):
            ratio = (ls.get("scanned") or 0) / ls.get("universe")
            add("L03", "PASS" if ratio >= 0.9 else ("WARN" if ratio >= 0.5 else "DEGRADED"),
                round(ratio, 3), "GEN3 scan %s/%s" % (ls.get("scanned"), ls.get("universe")))

    mf = jload(REPLICA_MANIFEST, {}) or {}
    mage = _age_min(mf.get("generated_at"))
    if mage is None:
        add("L04", "WARN", None, "복제본 manifest 없음/발행시각 없음")
    else:
        s = ("DEGRADED" if mage > LIGHT_RULES["replica_age_min_degraded"]
             else "WARN" if mage > LIGHT_RULES["replica_age_min_warn"] else "PASS")
        add("L04", s, round(mage, 1), "복제본 manifest age=%.1f분 status=%s" % (mage, mf.get("status")))

    d = jload(DASH_LOCAL, {}) or {}
    if d:
        dage = _age_min(d.get("generated_at"))
        if dage is not None:
            s = ("DEGRADED" if dage > LIGHT_RULES["dash_age_min_warn"] * 2
                 else "WARN" if dage > LIGHT_RULES["dash_age_min_warn"] else "PASS")
            add("L05", s, round(dage, 1), "대시보드 status.json age=%.1f분" % dage)
    sd = jload(WS / "scheduled-actions" / ACTIONS["selfdev"] / "state" / "rotation_status.json", {}) or {}
    if sd:
        _raw = str(sd.get("generated_at") or sd.get("at") or "").replace(" KST", "").replace(" ", "T")
        sage = _age_min(_raw)
        add("L06", "PASS" if (sage is not None and sage <= 90) else "WARN", (round(sage, 1) if sage else None),
            "자가발전 rotation age=%s status=%s" % (sage, sd.get("status")))
    cnt = {}
    for i in items:
        cnt[i["status"]] = cnt.get(i["status"], 0) + 1
    verdict = ("DEGRADED" if cnt.get("DEGRADED") else ("WARN" if cnt.get("WARN") else "PASS"))
    return dict(mode="light", at=iso(t), items=items, counts=cnt, verdict=verdict,
                elapsed_s=round(time.monotonic() - t0, 3), db_queries=0, files_only=True)


def precise_check() -> dict:
    """경량 + 기존 15항목 정밀 점검(p66 스크립트 그대로 위임). 정밀 점검 시간을 따로 기록한다."""
    t0 = time.monotonic()
    light = light_check()
    out_json = WORK / "precise_p66.json"
    WORK.mkdir(parents=True, exist_ok=True)
    timed_out = False
    try:
        p = subprocess.run([sys.executable, str(R / "p66_track_a_healthcheck.py"),
                            "--json", str(out_json), "--quiet"], capture_output=True, text=True,
                           timeout=PRECISE_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        timed_out = True
        p = subprocess.CompletedProcess(args=[], returncode=124, stdout="", stderr="timeout")
    heavy = jload(out_json, {}) or {}
    items = list(heavy.get("items") or [])
    cnt = {}
    for i in items:
        s = i.get("status")
        cnt[s] = cnt.get(s, 0) + 1
    rank = {"PASS": 0, "INFO": 0, "WARN": 1, "DEGRADED": 2}
    verdict = max([("DEGRADED" if cnt.get("DEGRADED") else ("WARN" if cnt.get("WARN") else "PASS")),
                   light["verdict"]], key=lambda s: rank[s])
    return dict(mode="precise", at=iso(now()), verdict=verdict, counts=cnt, items=items,
                rc=p.returncode, timed_out=timed_out, heavy_elapsed_s=heavy.get("elapsed_s"),
                total_elapsed_s=round(time.monotonic() - t0, 3), light=light,
                light_verdict=light["verdict"], light_elapsed_s=light["elapsed_s"])


# ══════════════════════════════════════════════════════════════ 알림 상태기계(중복 억제·복구)
def fingerprint(item):
    ev = str(item.get("evidence") or "")
    return "%s|%s|%s" % (item.get("id"), item.get("market") or "-", re.sub(r"\d+(\.\d+)?", "#", ev)[:60])


def alert_step(state, items, at, dedup_min=60, promote_after=3, recover_after=2):
    """알림 1회 분량을 상태에 반영하고 '지금 보낼 것'만 돌려준다.

    키 = (항목ID, 시장). 원인지문은 ⑴ 같은 원인의 반복 억제 ⑵ 다른 원인의 새 장애 즉시 통지에 쓴다.
      · 같은 키 + 같은 원인지문 → dedup_min(60분) 안에 1회만.
      · 원인지문이 바뀌면(장애 원인이 달라지면) 즉시 1회.
      · DEGRADED 가 promote_after(3)회 연속 지속 → '지속' 승격 1회.
      · WARN 은 즉시 보내지 않고 일일 요약으로만 센다.
      · DEGRADED 뒤 PASS recover_after(2)회 연속 → '복구' 1회, 이후 반복 없음.
    """
    send = []
    for it in items:
        key = "%s|%s" % (it.get("id"), it.get("market") or "-")
        fp = fingerprint(it)
        st = state["keys"].setdefault(key, dict(count=0, last_sent_ts=None, streak=0, pass_streak=0,
                                                flag=None, fp=None, daily=0))
        status = it.get("status")
        if status == "DEGRADED":
            st["streak"] += 1
            st["pass_streak"] = 0
            changed = fp != st["fp"]
            window_ok = st["last_sent_ts"] is None or (at - st["last_sent_ts"]) >= dedup_min * 60
            if changed or window_ok:
                send.append(dict(kind="degraded", key=key, at=at, item=it))
                st["last_sent_ts"] = at
                st["fp"] = fp
            if st["streak"] == promote_after:
                send.append(dict(kind="persist", key=key, at=at, item=it))
            st["flag"] = "DEGRADED"
        elif status == "WARN":
            st["daily"] += 1
            st["pass_streak"] = 0
        else:  # PASS / INFO
            st["streak"] = 0
            if st["flag"] == "DEGRADED":
                st["pass_streak"] += 1
                if st["pass_streak"] >= recover_after:
                    send.append(dict(kind="recovery", key=key, at=at, item=it))
                    st["flag"] = "PASS"
                    st["pass_streak"] = 0
                    st["last_sent_ts"] = at
    state["last_run_ts"] = at
    return send


def alerts_test() -> dict:
    """합성 시퀀스로 억제·승격·복구가 실제로 동작하는지 검증(실제 발송 없음)."""
    base = dict(id="HC03", market="UP", status="DEGRADED", evidence="day_seed ok=False reason=x1")
    ok = dict(id="HC03", market="UP", status="PASS", evidence="day_seed ok=True")
    st = dict(keys={})
    kbase = "%s|%s" % (base["id"], base["market"])
    t0 = 1_700_000_000.0
    log = []

    def step(items, minutes, note):
        out = alert_step(st, items, t0 + minutes * 60)
        log.append(dict(case=note, at_min=minutes, sent=[(s["kind"], s["key"]) for s in out]))
        return out

    s1 = step([base], 0, "첫 DEGRADED")
    s2 = step([base], 10, "10분 뒤 같은 DEGRADED(억제 기대)")
    s3 = step([base], 61, "61분 뒤 같은 DEGRADED(재발송 기대)")
    st["keys"][kbase]["streak"] = 0
    s4a = step([base], 62, "지속 1회차")
    # promote_after(3) 은 연속 카운트이므로 스트릭을 이어서 3회 만들기
    st["keys"][kbase]["last_sent_ts"] = t0 + 61 * 60
    s4b = step([base], 63, "지속 2회차")
    s4c = step([base], 64, "지속 3회차(승격 기대)")
    s5a = step([ok], 70, "PASS 1회(복구 아직)")
    s5b = step([ok], 72, "PASS 2회(복구 알림 기대)")
    s5c = step([ok], 90, "PASS 3회(반복 없음 기대)")
    got = dict(first=(len(s1) == 1 and s1[0]["kind"] == "degraded"),
               dedup_10m=(len(s2) == 0),
               resend_61m=any(x["kind"] == "degraded" for x in s3),
               promote=(any(x["kind"] == "persist" for x in (s4a + s4b + s4c))),
               recovery_after_2pass=(any(x["kind"] == "recovery" for x in s5b)),
               no_repeat_after_recovery=(len(s5c) == 0))
    return dict(log=log, checks=got, all_ok=all(got.values()),
                rules=dict(dedup_min=60, promote_after=3, recover_after=2,
                           warn="일일 요약만", storage="state/last_alert.json"))


# ══════════════════════════════════════════════════════════════ 독립 외부 감시
def independent_check(url=DASH_URL, stale_min=10.0, max_age_min_for_test=None) -> dict:
    """공개 대시보드 JSON 만으로 판정한다(예약·플랫폼 상태와 무관한 외부 감시 경로).

    90분 전체 정지를 가정하려면 `generated_at` 이 갱신되지 않는 것만 보면 된다.
    """
    t0 = time.monotonic()
    out = dict(url=url, at=iso(now()), fetched=False, stale_min_threshold=stale_min)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "p69-independent-watch"})
        with urllib.request.urlopen(req, timeout=15) as r:
            body = r.read(200000)
        d = json.loads(body.decode("utf-8"))
        gen = d.get("generated_at")
        age = _age_min(gen)
        out.update(fetched=True, generated_at=gen, age_min=round(age, 2),
                   http_bytes=len(body), schema=d.get("schema"))
        out["verdict"] = "OK" if age <= stale_min else "STALE_ALERT"
        # 90분 정지 시나리오: 같은 판정기를 90분 지난 값에 적용
        fake = (now() - timedelta(minutes=90)).isoformat(timespec="seconds")
        fake_age = (now() - datetime.fromisoformat(fake)).total_seconds() / 60.0
        out["simulated_90min"] = dict(generated_at=fake, age_min=round(fake_age, 1),
                                      verdict=("OK" if fake_age <= stale_min else "STALE_ALERT"))
    except Exception as exc:  # noqa: BLE001
        out.update(fetched=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                   verdict="STALE_ALERT")
    out["elapsed_s"] = round(time.monotonic() - t0, 3)
    out["independence"] = dict(requires_platform=False, requires_scheduled_action=False,
                               transport="HTTPS GET (공개 GitHub Pages)",
                               registration="미등록 — 외부 무료 cron 등록은 승인 필요")
    return out


# ══════════════════════════════════════════════════════════════ 부하 벤치
LOAD_CODE = r'''
import hashlib, os, sqlite3, sys, time
mode, secs, path = sys.argv[1], float(sys.argv[2]), sys.argv[3]
end = time.time() + secs
if mode == "io":
    while time.time() < end:
        try:
            c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=5)
            c.execute("pragma query_only=1")
            c.execute("select count(*) from candles_1m").fetchone()
            c.execute("select max(ts_kst) from candles_1m").fetchone()
            c.close()
        except Exception:
            time.sleep(0.05)
else:
    h = hashlib.sha256()
    while time.time() < end:
        h.update(os.urandom(1 << 18))
'''


def _gen3_snapshot():
    g = jload(GEN3, {}) or {}
    ls = g.get("last_scan") or {}
    return dict(run_count=g.get("run_count"), last_run_at=g.get("last_run_at"),
                universe=ls.get("universe"), scanned=ls.get("scanned"), scan_ms=ls.get("scan_ms"),
                seed_ok=(ls.get("day_seed") or {}).get("ok"))


def _hb_snapshot():
    out = {}
    for k in ("up_collect", "up_forward", "p1p2"):
        last, _ = hb_last(k)
        out[k] = iso(last) if last else None
    return out


def bench(n_light=20, n_precise=6, load_s=30.0, n_light_load=10, n_precise_load=2) -> dict:
    WORK.mkdir(parents=True, exist_ok=True)
    db = (WS / "scheduled-actions" / ACTIONS["up_collect"] / "state" / "upbit_1m.db")
    lt, pt = [], []
    for _ in range(n_light):
        lt.append(light_check()["elapsed_s"])
    for _ in range(n_precise):
        pt.append(precise_check()["total_elapsed_s"])
    normal = dict(light_s=lt, precise_s=pt,
                  light=dict(p50=round(statistics.median(lt), 3), p95=round(max(lt), 3),
                             p99=round(max(lt), 3), max=round(max(lt), 3), n=len(lt)),
                  precise=dict(p50=round(statistics.median(pt), 3),
                               p95=round(sorted(pt)[max(0, int(0.95 * len(pt)) - 1)], 3),
                               p99=round(max(pt), 3), max=round(max(pt), 3), n=len(pt)))
    gen0, hb0 = _gen3_snapshot(), _hb_snapshot()
    load = {}
    if load_s > 0:
        procs = [subprocess.Popen([sys.executable, "-c", LOAD_CODE, "io", str(load_s), str(db)]),
                 subprocess.Popen([sys.executable, "-c", LOAD_CODE, "cpu", str(load_s), str(db)])]
        time.sleep(1.0)
        ltl, lpt = [], []
        t_end = time.monotonic() + load_s
        for _ in range(n_light_load):
            if time.monotonic() > t_end - 3:
                break
            ltl.append(light_check()["elapsed_s"])
        for _ in range(n_precise_load):
            if time.monotonic() > t_end - 5:
                break
            lpt.append(precise_check()["total_elapsed_s"])
        for p in procs:
            try:
                p.wait(timeout=max(5, load_s))
            except subprocess.TimeoutExpired:
                p.kill()
        load = dict(light_s=ltl, precise_s=lpt,
                    light=dict(p50=round(statistics.median(ltl), 3), max=round(max(ltl), 3), n=len(ltl)) if ltl else None,
                    precise=dict(p50=round(statistics.median(lpt), 3), max=round(max(lpt), 3), n=len(lpt)) if lpt else None,
                    load_generators=2, load_seconds=load_s,
                    load_io_db=str(db.relative_to(WS)))
    gen1, hb1 = _gen3_snapshot(), _hb_snapshot()
    impact = dict(gen3_before=gen0, gen3_after=gen1,
                  gen3_new_runs=(gen1.get("run_count") or 0) - (gen0.get("run_count") or 0),
                  collector_before=hb0, collector_after=hb1,
                  note="감시 중 GEN3 회차·수집기 하트비트가 계속 진행되는지(=감시가 멈춰 세우지 않는지) 확인")
    # 읽기 전용 쿼리 최대 소요(정밀 점검이 도는 쿼리 중 가장 무거운 것과 같은 형태)
    mx = {}
    c = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=10)
    c.execute("pragma query_only=1")
    for label, q in (("count_candles", "select count(*) from candles_1m"),
                     ("max_ts", "select max(ts_kst) from candles_1m"),
                     ("groupby_market", "select market, max(ts_kst) from candles_1m group by market")):
        t = time.monotonic()
        try:
            c.execute(q).fetchone()
            mx[label] = round(time.monotonic() - t, 3)
        except sqlite3.Error as exc:
            mx[label] = "error:%s" % exc
    c.close()
    return dict(normal=normal, under_load=load, impact=impact, max_readonly_query_s=mx,
                verdicts=dict(light_within_seconds=(normal["light"]["p95"] <= 3.0),
                              precise_bounded=(normal["precise"]["p95"] <= 30.0),
                              separate_ok=(normal["light"]["p95"] < normal["precise"]["p50"])))


def impact_from_logs(windows=None) -> dict:
    """하트비트 로그의 '회차 소요(초)'를 구간별로 비교해 감시·부하가 수집기/GEN3 회차에 준 영향을 본다.

    하트비트 한 줄 형식: `YYYY-MM-DD HH:MM:SS KST<tab>상태<tab>NNs` — 마지막 필드가 회차 소요다.
    """
    import statistics as st
    windows = windows or dict(
        heavy=("2026-11-23T13:05:00", "2026-11-23T13:35:00"),   # 대용량 I/O 시험(스냅숏·복사·kill)
        bench=("2026-11-23T13:50:00", "2026-11-23T14:05:00"),   # 건강점검 벤치 구간
        quiet=("2026-11-23T11:30:00", "2026-11-23T12:20:00"))
    out = {}
    for key in ("up_collect", "up_forward", "p1p2", "selfdev"):
        p = WS / "scheduled-actions" / ACTIONS[key] / "state" / "check_heartbeat.log"
        rows = []
        try:
            for line in p.read_text(encoding="utf-8", errors="replace").split("\n"):
                m = HB_RE.match(line)
                if not m:
                    continue
                t = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST)
                dur = None
                dm = re.findall(r"(\d+(?:\.\d+)?)s", m.group(2))
                if dm:
                    dur = float(dm[-1])
                rows.append((t, dur, m.group(2)))
        except Exception:  # noqa: BLE001
            out[key] = dict(error="no_heartbeat")
            continue
        res = {}
        for name, (a, b) in windows.items():
            A = _parse(a)
            B = _parse(b)
            sel = [(t, d) for t, d, _ in rows if A <= t <= B]
            ds = [d for _, d in sel if d is not None]
            gaps = [(sel[i + 1][0] - sel[i][0]).total_seconds() / 60.0 for i in range(len(sel) - 1)]
            res[name] = dict(runs=len(sel), sec_p50=(round(st.median(ds), 1) if ds else None),
                             sec_max=(round(max(ds), 1) if ds else None),
                             gap_max_min=(round(max(gaps), 1) if gaps else None),
                             expected_gap_min=5.0)
        out[key] = res
    return dict(windows={k: list(v) for k, v in windows.items()}, by_action=out,
                note=("heavy 구간은 이번 작업의 대용량 복사·스냅숏·kill 시험 시간대다. 감시 자체(경량 0.05초·"
                      "정밀 14초)의 영향은 bench 구간 회차 소요로 본다."))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--light", action="store_true")
    ap.add_argument("--precise", action="store_true")
    ap.add_argument("--bench", type=int, default=0, help="정밀 점검 반복 횟수(0=벤치 안 함)")
    ap.add_argument("--alerts", action="store_true")
    ap.add_argument("--independent", action="store_true")
    ap.add_argument("--impact", action="store_true")
    ap.add_argument("--json", default=str(WORK / "healthcheck_results.json"))
    args = ap.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    out = dict(run_at=iso(now()), task="제69차 트랙A 5항 건강점검 부하·분리")
    if Path(args.json).exists():          # 단계별 실행을 한 파일에 쌓는다
        try:
            out.update(json.loads(Path(args.json).read_text(encoding="utf-8")))
            out["run_at"] = iso(now())
        except Exception:  # noqa: BLE001
            pass
    if args.light or not (args.precise or args.bench or args.alerts or args.independent):
        out["light"] = light_check()
    if args.precise:
        out["precise"] = precise_check()
    if args.alerts:
        out["alerts"] = alerts_test()
    if args.independent:
        out["independent"] = independent_check()
    if args.impact:
        out["impact_logs"] = impact_from_logs()
    if args.bench:
        out["bench"] = bench(n_precise=max(1, args.bench))
    Path(args.json).write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    if "light" in out:
        print("light:", out["light"]["verdict"], out["light"]["elapsed_s"], "s", out["light"]["counts"])
    if "precise" in out:
        print("precise:", out["precise"]["verdict"], out["precise"]["total_elapsed_s"], "s",
              "(정밀만", out["precise"]["heavy_elapsed_s"], "s)")
    print("wrote", args.json)
    return 0


if __name__ == "__main__":
    sys.exit(main())
