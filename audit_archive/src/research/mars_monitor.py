#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""A141 [피클 연구] — 피클 연구 가동 감시 · 3시간 중간보고 · 중요 이벤트 텔레그램.

기존 승인된 텔레그램 설정(`research/.telegram_config.json`)과 `telegram_reporter.Telegram`을
읽기 전용으로 재사용한다. 토큰·chat_id 는 어떤 출력에도 찍지 않는다.

원칙(지시 GPT-PICKLE-MARS-MONITOR-20261206-01)
  · 신규 예약·신규 AI 회차·API 수집량·비용 증가 없음. 기존 3시간 `check.sh`(0원 Python)에서만 돈다.
  · 기존 04시 종합보고·급등 알림과 별도 제목 `[피클 연구]`, 독립 중복키(`mars:`).
  · 기존 신호·추천·승격·실거래(live_enabled=false)·embargo·타 예약 불변.
  · 발송 성공은 HTTP 200/ok/message_id/시각을 원장에 기록. 단말 수신/열람은 unmeasured.
  · 같은 사건 중복 발송 금지. 정상 제작 중 불필요한 중단 금지(모든 오류는 삼키고 exit 0).

CLI
  python3 research/mars_monitor.py tick [--quiet] [--dry-run]
  python3 research/mars_monitor.py status [--json]
  python3 research/mars_monitor.py send-status [--force] [--reason 첫보고]
  python3 research/mars_monitor.py selftest          # 격리 임시폴더 + 모의 발송
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WORKSPACE = Path("/workspace")
RESEARCH = WORKSPACE / "research"
STATE = RESEARCH / ".mars_monitor" / "state"
HEARTBEAT = STATE / "heartbeat.jsonl"
TICKS = STATE / "ticks.jsonl"
SENDS = STATE / "sends.jsonl"
SENT_KEYS = STATE / "sent_keys.json"
LAST_TICK = STATE / "last_tick.json"
DELIVERY = STATE / "delivery.jsonl"
OUTBOX_CACHE = STATE / "outbox_cache.json"
SCHED_CACHE = STATE / "scheduler_scan.json"
LOCK = STATE / "monitor.lock"

ENGINE_DIR = WORKSPACE / "research_isolated" / "engine_v2_20261206"
ENGINE_LEDGER = ENGINE_DIR / "engine_v2_forward_ledger.jsonl"
ENGINE_STATE = ENGINE_DIR / "run" / "state"
# A144(2026-12-06): 24시간 무인 상시 러너의 원장·요약. 같은 엔진(ENGINE-V2-FWD-20261206-01)의
# 실시간 가동 기록이므로 **별도 원장을 함께 읽어** 가동/정체/복구 판단에 합친다(발송 규칙은 그대로).
AO_ACTION = WORKSPACE / "scheduled-actions" / "🔁-engine_v2-상시-가동"
ALWAYS_ON_LEDGER = AO_ACTION / "state" / "ledger.jsonl"
ALWAYS_ON_SUMMARY = AO_ACTION / "state" / "summary.json"
ALWAYS_ON_WINDOWS = AO_ACTION / "state" / "windows"
FULLAUTO = RESEARCH / ".fullauto" / "state"
# A150: 5분 실행기가 남기는 로컬 검증알림 outbox(실행실패/연구정체/중복채점/복구/새 채점).
#   네트워크·AI 없이 파일만 읽는다. 없으면 기능 꺼짐(실패로 보지 않는다).
EVIDENCE_OUTBOX = WORKSPACE / "research_isolated" / "a145_loop_ops_20261206" / "state" / "ao_evidence" / "evidence_outbox.jsonl"
SCHED_ACTIONS = WORKSPACE / "scheduled-actions"

TITLE = "[피클 연구]"
DEDUPE_NS = "mars:"
STATUS_MIN_GAP_S = 2 * 3600 + 30 * 60      # 3시간 주기에서 중복 발송 방지
STAGNATION_TICKS = 2                        # 2회 연속 신규 실행 증거 없음
MAX_EVENTS_PER_TICK = 2
LEDGER_MAX_BYTES = 32 * 1024 * 1024

SHEET_ID = "14UxDLomFVz6tBq_NNXXHJnJCJ6sINmoX7rcfibiRrbI"
ACCOUNT = "<EMAIL_REDACTED>"


# ---------------------------------------------------------------- util
def now_kst():
    return datetime.now(KST)


def iso(dt=None):
    return (dt or now_kst()).isoformat(timespec="seconds")


def read_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def write_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def append_jsonl(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    line = (json.dumps(obj, ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")
    fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)


def read_jsonl(path, limit=None):
    out = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except Exception:
                    continue
    except FileNotFoundError:
        return []
    return out[-limit:] if limit else out


def sha(text):
    return hashlib.sha256(str(text).encode("utf-8")).hexdigest()


def fmt_pct(x, nd=2):
    return "미검증" if x is None else ("%+.*f%%" % (nd, x * 100))


def _age_min(ts_kst):
    try:
        dt = datetime.fromisoformat(str(ts_kst))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=KST)
        return (now_kst() - dt).total_seconds() / 60.0
    except Exception:
        return None


def human_age(mins):
    if mins is None:
        return "미상"
    if mins < 60:
        return "%d분 전" % int(mins)
    if mins < 60 * 24:
        return "%d시간 %d분 전" % (int(mins // 60), int(mins % 60))
    return "%d일 전" % int(mins // 1440)


# ---------------------------------------------------------------- collect
def collect_engine(prev):
    """엔진 heartbeat·동결/만기/유효채점/실패·체크포인트·정체 원인."""
    out = {"available": False, "ledger": str(ENGINE_LEDGER),
           "ledgers": [str(ENGINE_LEDGER)] + ([str(ALWAYS_ON_LEDGER)] if ALWAYS_ON_LEDGER.exists() else [])}
    records = []
    try:
        if not ENGINE_LEDGER.exists() and not ALWAYS_ON_LEDGER.exists():
            out["reason"] = "원장 없음"
            return out
        for p_ in (ENGINE_LEDGER, ALWAYS_ON_LEDGER):
            if not p_.exists():
                continue
            if p_.stat().st_size > LEDGER_MAX_BYTES:
                out.setdefault("skipped", []).append("%s(>32MB)" % p_.name)
                continue
            with open(p_, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        r_ = json.loads(line)
                    except Exception:
                        continue
                    r_.setdefault("_ledger", p_.name)
                    records.append(r_)
        out["available"] = bool(records) or ENGINE_LEDGER.exists()
        if not out["available"]:
            out["reason"] = "원장 없음"
            return out
    except Exception as exc:  # noqa: BLE001
        out["reason"] = "%s: %s" % (type(exc).__name__, exc)
        return out

    kinds = {}
    status = {}
    last_ts = None
    last_kst = None
    for r in records:
        k = r.get("kind") or "?"
        kinds[k] = kinds.get(k, 0) + 1
        st = r.get("status") or k
        status[st] = status.get(st, 0) + 1
        ts = r.get("graded_at_kst") or r.get("decision_kst") or r.get("ack_time_kst")
        if ts and (last_kst is None or str(ts) > str(last_kst)):
            last_kst = str(ts)
    try:
        mtime = datetime.fromtimestamp(ENGINE_LEDGER.stat().st_mtime, KST).isoformat(timespec="seconds")
        if last_kst is None or mtime > last_kst:
            last_kst = mtime
    except Exception:
        pass
    last_ts = last_kst
    hashes = [r.get("record_hash") for r in records if r.get("record_hash")]
    seen_before = set(prev.get("engine_hashes") or [])
    new_hashes = [h for h in hashes if h not in seen_before]
    new_records = [r for r in records if r.get("record_hash") in set(new_hashes)]

    ckpt = []
    try:
        ckpt = sorted(ENGINE_STATE.glob("*.json")) if ENGINE_STATE.exists() else []
        if ALWAYS_ON_WINDOWS.exists():
            ckpt = ckpt + sorted(ALWAYS_ON_WINDOWS.glob("*.json"))
    except Exception:
        ckpt = []
    ckpt_latest = None
    if ckpt:
        try:
            ckpt_latest = datetime.fromtimestamp(max(p.stat().st_mtime for p in ckpt), KST) \
                .isoformat(timespec="seconds")
        except Exception:
            ckpt_latest = None
    ckpt_new = [p.name for p in ckpt if p.name not in set(prev.get("engine_ckpt_files") or [])]

    streak = int(prev.get("stagnation_streak") or 0)
    first_observation = not (prev.get("engine_hashes") or prev.get("engine_ckpt_files"))
    fresh_evidence = (bool(new_hashes) or bool(ckpt_new)) and not first_observation
    if first_observation:
        streak = 0          # 첫 관측은 기준선만 잡는다(가동으로 오인하지 않는다)
    else:
        streak = 0 if fresh_evidence else streak + 1

    last_age = _age_min(last_ts) if last_ts else None
    maturities, _mseen = [], set()
    for _r in [r for r in records if r.get("kind") == "MATURITY"]:
        _k = _r.get("forecast_record_hash")
        if _k in _mseen:
            continue          # 같은 동결의 중복 채점(2026-12-06 A144 멱등 결함)은 1건만 센다
        _mseen.add(_k)
        maturities.append(_r)
    out.update({
        "kinds": kinds, "status": status, "records": len(records),
        "last_record_kst": last_ts, "last_record_age_min": round(last_age, 1) if last_age is not None else None,
        "n_frozen": status.get("FROZEN", 0),
        "n_maturity": len(maturities),
        "n_seal_late": status.get("SEAL_LATE", 0),
        "n_maturity_refused": kinds.get("MATURITY_REFUSED", status.get("MATURITY_REFUSED", 0)),
        "n_executor_timeout": status.get("MISSED_EXECUTOR_TIMEOUT", 0),
        "checkpoints": len(ckpt), "checkpoint_latest_kst": ckpt_latest,
        "new_record_hashes": new_hashes, "new_records": new_records,
        "new_checkpoint_files": ckpt_new, "first_observation": first_observation,
        "fresh_evidence": fresh_evidence, "stagnation_streak": streak,
        "stagnant": streak >= STAGNATION_TICKS,
        "recent_maturity": [{
            "decision_kst": r.get("decision_kst"),
            "pool": (r.get("pool_summary") or {}),
            "hit_rate_known": (r.get("pool_summary") or {}).get("hit_rate_known"),
            "mean_net_barrier": (r.get("pool_summary") or {}).get("mean_net_barrier"),
            "n_known": (r.get("pool_summary") or {}).get("known"),
            "n_eligible": r.get("pool_eligible"),
        } for r in maturities[-3:]],
        "ledger_hashes": hashes[-400:],
        "ckpt_files": [p.name for p in ckpt][-200:],
        "always_on": collect_always_on(),
    })
    return out


def collect_always_on():
    """A144 상시 러너 상태(요약 파일). 없으면 on=False — 실패로 보지 않는다."""
    s = read_json(ALWAYS_ON_SUMMARY, {}) or {}
    if not s:
        return {"on": False, "reason": "요약 없음(첫 회차 전)"}
    last = s.get("last_run") or {}
    st = s.get("stagnation") or {}
    return {"on": True, "updated_kst": s.get("updated_kst"),
            "counters": s.get("counters") or {},
            "last_outcome": last.get("outcome"), "last_run_kst": last.get("started_kst"),
            "lead_before_D": last.get("lead_before_D"),
            "minutes_since_freeze": st.get("minutes_since_freeze"),
            "minutes_since_maturity": st.get("minutes_since_maturity"),
            "judgement": st.get("judgement"),
            "last_freeze": s.get("last_freeze"), "last_maturity": s.get("last_maturity")}


def collect_evidence(prev):
    """A150 로컬 outbox — 마지막으로 본 시각 이후 새 상태변화만. 중복은 실행기가 이미 막는다."""
    after = (prev or {}).get("evidence_seen_at")
    new, counts = [], {}
    try:
        for r in read_jsonl(EVIDENCE_OUTBOX, limit=200):
            k = r.get("kind") or "?"
            counts[k] = counts.get(k, 0) + 1
            if after and (r.get("at") or "") <= after:
                continue
            new.append(r)
    except Exception:
        pass
    return {"ok": EVIDENCE_OUTBOX.exists(), "new": new[-2:], "counts": counts, "seen_at": iso()}


def last_telegram_receipt():
    """마지막 실제 텔레그램 서버 수락 기록(3623 등). 이후 수신/열람은 미측정으로 둔다."""
    rows = read_jsonl(DELIVERY, limit=50) or []
    for r in reversed(rows):
        if r.get("message_id") and (r.get("ok") or r.get("http_status") == 200):
            return {"message_id": str(r["message_id"]), "at": r.get("sent_at") or r.get("at"),
                    "terminal_received": (r.get("stages") or {}).get("terminal_received", "unmeasured")}
    sends = read_jsonl(SENDS, limit=50) or []
    for r in reversed(sends):
        if r.get("message_id") and r.get("ok"):
            return {"message_id": str(r["message_id"]), "at": r.get("sent_at") or r.get("at"),
                    "terminal_received": "unmeasured"}
    return {}


def scan_scheduler():
    """이 엔진을 도는 정기 예약이 있는지 (24시간 캐시). 없으면 정체 원인은 '예약 없음'."""
    cached = read_json(SCHED_CACHE, None)
    if cached and _age_min(cached.get("at")) is not None and _age_min(cached["at"]) < 24 * 60:
        return cached
    hits, next_run = [], None
    try:
        for d in sorted(SCHED_ACTIONS.iterdir()):
            if not d.is_dir():
                continue
            for name in ("check.sh", "action.md"):
                p = d / name
                if not p.exists():
                    continue
                try:
                    text = p.read_text(encoding="utf-8", errors="replace")
                except Exception:
                    continue
                if "engine_v2" in text or "mars_monitor" in text:
                    hits.append(d.name)
                    meta = read_json(d / "meta.json", {}) or {}
                    if meta.get("next_run_at"):
                        next_run.append(meta["next_run_at"])
                    break
    except Exception:
        pass
    rec = {"at": iso(), "engine_scheduled_by": sorted(set(hits)), "next_run_at": next_run}
    try:
        write_json(SCHED_CACHE, rec)
    except Exception:
        pass
    return rec


def collect_fullauto():
    out = {}
    try:
        tasks = read_json(FULLAUTO / "tasks.json", {}) or {}
        items = tasks.get("tasks") if isinstance(tasks, dict) else tasks
        if isinstance(items, dict):
            items = list(items.values())
        counts = {}
        for t in items or []:
            st = (t or {}).get("state") or "?"
            counts[st] = counts.get(st, 0) + 1
        out["tasks"] = counts
        out["tasks_total"] = sum(counts.values())
    except Exception as exc:  # noqa: BLE001
        out["tasks_error"] = "%s" % type(exc).__name__
    cycles = read_jsonl(FULLAUTO / "cycles.jsonl", limit=1)
    if cycles:
        c = cycles[-1]
        out["last_cycle"] = {"at": c.get("at") or c.get("started_at"),
                             "status": c.get("status"), "tasks_run": c.get("tasks_run")}
    cur = read_json(FULLAUTO / "ledger_cursor.json", {}) or {}
    out["ledger_cursor"] = {"message_id": cur.get("message_id"), "at": cur.get("at")}
    q = read_jsonl(FULLAUTO / "outbox_queue.jsonl")
    latest = {}
    for r in q:
        if r.get("qid"):
            latest.setdefault(r["qid"], {}).update(r)
    out["outbox_queued"] = sum(1 for v in latest.values() if v.get("state") == "queued")
    return out


def collect_outbox(prev_cache=None):
    """PICKLE_OUTBOX 요약 — 10분 캐시. 실패해도 캐시로 대신하고 '미확인'을 밝힌다."""
    cached = read_json(OUTBOX_CACHE, None)
    if cached and _age_min(cached.get("at")) is not None and _age_min(cached["at"]) < 10:
        return cached
    res = {"at": iso(), "ok": False, "rows": None, "last_id": None, "source": "gog"}
    try:
        cp = subprocess.run(
            ["gog", "--readonly", "--account", ACCOUNT, "sheets", "get", SHEET_ID, "PICKLE_OUTBOX!A2:A"],
            capture_output=True, text=True, timeout=25)
        env = None
        for line in (cp.stdout or "").splitlines():
            if line.startswith('{"ok"'):
                try:
                    env = json.loads(line)
                except Exception:
                    env = None
        if cp.returncode == 0 and env and env.get("ok"):
            vals = (env.get("data") or {}).get("values") or []
            ids = [v[0] for v in vals if isinstance(v, list) and v and isinstance(v[0], str)
                   and v[0].strip()]
            res.update({"ok": True, "rows": len(ids), "last_id": ids[-1] if ids else None})
    except Exception as exc:  # noqa: BLE001
        res["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
    if not res["ok"]:
        if cached:
            cached = dict(cached)
            cached["stale"] = True
            cached["error"] = res.get("error") or "read failed"
            return cached
        res["stale"] = True
    try:
        write_json(OUTBOX_CACHE, {k: v for k, v in res.items() if k != "stale"})
    except Exception:
        pass
    return res


# ---------------------------------------------------------------- events
def _rec_key(kind, r):
    return DEDUPE_NS + "evt:" + kind + ":" + str(r.get("record_hash") or
                                                  "%s-%s" % (kind, r.get("decision_kst")))


def build_events(engine, fullauto, prev, evidence=None):
    ev = []
    # 첫 관측(기준선)에서는 과거 원장을 '신규 사건'으로 재발송하지 않는다.
    #   이미 A136 보고에 있던 지난 장애를 새 알림처럼 보내면 소음이 된다. 상태 보고가 요약한다.
    first_obs = not (prev.get("engine_hashes") or prev.get("engine_ckpt_files"))
    if engine.get("available") and not first_obs:
        for r in engine.get("new_records") or []:
            kind = r.get("kind")
            st = r.get("status")
            if kind == "FREEZE_ATTEMPT" and st == "FROZEN":
                # 새 엔진 가동: 정체 뒤 첫 동결이거나 60분 이상 공백 뒤 첫 동결일 때만 알린다.
                gap = _age_min(prev.get("engine_last_record_kst")) if prev.get("engine_last_record_kst") else None
                if prev.get("stagnation_streak", 0) >= 1 or (gap is not None and gap >= 60):
                    ev.append({"key": _rec_key("engine_started", r), "kind": "engine_started",
                               "severity": "info",
                               "lines": ["신규 동결 %s" % r.get("decision_kst"),
                                         "적격 %s · 유동성 %s · 차단 %s"
                                         % (r.get("n_eligible"), r.get("n_liq_cohort"),
                                            r.get("n_blocked"))]})
            elif kind == "MATURITY":
                ps = r.get("pool_summary") or {}
                hit = ps.get("hit_rate_known")
                net = ps.get("mean_net_barrier")
                improved = (net is not None and net > 0) or (hit is not None and hit >= 0.10)
                if improved:
                    ev.append({"key": _rec_key("maturity_gain", r), "kind": "maturity_gain",
                               "severity": "info",
                               "lines": ["만기 성과 %s" % r.get("decision_kst"),
                                         "적격 %s 관측 %s · 적중 %s · 비용후 %s/건"
                                         % (r.get("pool_eligible"), ps.get("known"),
                                            ("%.1f%%" % (hit * 100)) if hit is not None else "미검증",
                                            fmt_pct(net))]})
            elif kind == "SEAL_LATE":
                ev.append({"key": _rec_key("seal_late", r), "kind": "seal_late", "severity": "warn",
                           "lines": ["동결 지연(SEAL_LATE) %s" % (r.get("decision_kst") or "-"),
                                     "이 창은 채점 거부 · 분모에는 남김"]})
            elif st == "MISSED_EXECUTOR_TIMEOUT":
                ev.append({"key": _rec_key("executor_timeout", r), "kind": "executor_timeout",
                           "severity": "warn",
                           "lines": ["실행기 실패 %s" % (r.get("decision_kst") or "-"),
                                     "셸 제한시간 초과로 기록 전 중단 · 창은 분모 유지"]})
            elif kind == "MATURITY_REFUSED":
                ev.append({"key": _rec_key("maturity_refused", r), "kind": "maturity_refused",
                           "severity": "warn",
                           "lines": ["만기 채점 거부 %s" % (r.get("decision_kst") or "-"),
                                     "사유: %s" % str(r.get("reason") or r.get("note") or "미기록")[:80]]})
    if engine.get("stagnant") and (prev.get("stagnation_streak") or 0) < STAGNATION_TICKS:
        ev.append({"key": DEDUPE_NS + "evt:stagnation:%d" % engine["stagnation_streak"],
                   "kind": "stagnation", "severity": "warn",
                   "lines": ["정체: %d회 연속 신규 실행 증거 없음" % engine["stagnation_streak"],
                             "마지막 기록 %s · 원인 %s"
                             % (engine.get("last_record_kst") or "미상",
                                engine.get("stagnation_cause") or "확인 중")]})
    if prev.get("stagnant") and not engine.get("stagnant") and engine.get("fresh_evidence"):
        ev.append({"key": DEDUPE_NS + "evt:recovery:%s" % str(engine.get("last_record_kst")),
                   "kind": "recovery", "severity": "info",
                   "lines": ["정체에서 복구", "마지막 기록 %s" % (engine.get("last_record_kst") or "-")]})
    prev_failed = (prev.get("fullauto") or {}).get("tasks", {}).get("FAILED", 0)
    now_failed = (fullauto.get("tasks") or {}).get("FAILED", 0)
    if now_failed > prev_failed:
        ev.append({"key": DEDUPE_NS + "evt:fullauto_failed:%d" % now_failed,
                   "kind": "fullauto_failed", "severity": "warn",
                   "lines": ["FULLAUTO 실패 작업 %d건(이전 %d건)" % (now_failed, prev_failed),
                             "다음 3시간 회차에서 원인 확인"]})
    # A150 검증알림 — 실행기가 만든 상태변화 이벤트를 그대로 1회 전달(중복 키는 Sender가 막는다).
    for e in ((evidence or {}).get("new") or []):
        k = e.get("kind")
        label = {"EXEC_FAILURE": "실행 실패", "RESEARCH_STALL": "연구 정체",
                 "DUPLICATE_GRADE": "중복 채점", "RECOVERY": "복구",
                 "NEW_GRADE": "검증 성과", "UNKNOWN": "미확인"}.get(k, k)
        ev.append({"key": DEDUPE_NS + "evt:evid:" + str(e.get("key")),
                   "kind": "evidence_" + str(k).lower(), "kind_label": label,
                   "severity": e.get("severity") or "info",
                   "lines": list(e.get("lines") or [])[:3]})
    ev.sort(key=lambda e: 0 if e["severity"] == "warn" else 1)
    return ev[:MAX_EVENTS_PER_TICK]


# ---------------------------------------------------------------- messages
def status_key():
    n = now_kst()
    block = (n.hour // 3) * 3
    return DEDUPE_NS + "status:%s-%02d" % (n.strftime("%Y%m%d"), block)


def render_status(engine, fullauto, outbox):
    n = now_kst()
    L = ["%s %s · 3시간 점검" % (TITLE, n.strftime("%m-%d %H:%M"))]
    if engine.get("available"):
        L.append("· 엔진: 동결 %d · 만기 %d · 지연거부 %d · 실행실패 %d"
                 % (engine.get("n_frozen", 0), engine.get("n_maturity", 0),
                    engine.get("n_seal_late", 0), engine.get("n_executor_timeout", 0)))
        if engine.get("stagnant"):
            L.append("· 정체: %d회 연속 신규 없음 — 원인 %s · 다음 실행 %s"
                     % (engine.get("stagnation_streak"), engine.get("stagnation_cause") or "확인 중",
                        engine.get("next_run") or "미정"))
        elif (engine.get("last_record_age_min") or 0) > 90:
            L.append("· 지연: 마지막 기록 %s · 신규 실행 없음 — 원인 %s · 다음 실행 %s"
                     % (human_age(engine.get("last_record_age_min")),
                        engine.get("stagnation_cause") or "확인 중",
                        engine.get("next_run") or "미정"))
        else:
            L.append("· 가동: 신규 기록 %d건 · 체크포인트 %d개%s"
                     % (len(engine.get("new_record_hashes") or []), engine.get("checkpoints", 0),
                        render_ao(engine.get("always_on") or {})))
        mat = engine.get("recent_maturity") or []
        if mat:
            L.append("· 최근 만기: " + " / ".join(
                "%s %s(%d/%d 관측)"
                % (str(m.get("decision_kst", ""))[11:16], fmt_pct(m.get("mean_net_barrier")),
                   m.get("n_known") or 0, m.get("n_eligible") or 0) for m in mat[-2:]))
        else:
            L.append("· 성적: 만기 채점 0건(미검증)")
    else:
        L.append("· 엔진: 확인 불가(%s)" % (engine.get("reason") or "원장 없음"))
    t = fullauto.get("tasks") or {}
    L.append("· 연구: 작업 %d개(완료 %d·막힘 %d·실패 %d) · 대기 %d · 최근 회차 %s"
             % (fullauto.get("tasks_total", 0), t.get("REPORTED", 0) + t.get("DONE", 0),
                t.get("BLOCKED", 0), t.get("FAILED", 0), fullauto.get("outbox_queued", 0),
                (fullauto.get("last_cycle") or {}).get("status") or "미상"))
    ec = (engine.get("evidence") or {}).get("counts") or {}
    if ec:
        L.append("· 검증알림: 실행실패 %d · 정체 %d · 중복채점 %d · 새채점 %d"
                 % (ec.get("EXEC_FAILURE", 0), ec.get("RESEARCH_STALL", 0),
                    ec.get("DUPLICATE_GRADE", 0), ec.get("NEW_GRADE", 0)))
    if outbox.get("ok"):
        L.append("· 공동원장: PICKLE_OUTBOX %s행 · 마지막 %s%s"
                 % (outbox.get("rows"), (outbox.get("last_id") or "-")[:40],
                    (" (캐시 %s 기준)" % str(outbox.get("at") or "")[5:16]) if outbox.get("stale") else ""))
    else:
        L.append("· 공동원장: 확인 실패%s" % (" (마지막 확인값)" if outbox.get("rows") is not None else ""))
    tg = engine.get("last_telegram") or {}
    if tg.get("message_id"):
        L.append("· 알림 %s 서버수락 %s · 이후 수신 %s · 급등/04시와 별도"
                 % (tg["message_id"], str(tg.get("at") or "-")[5:16], tg.get("terminal_received") or "미측정"))
    else:
        L.append("· 단말 수신/열람 미측정 · 기존 급등 알림·04시 보고와 별도")
    return "\n".join(L[:8])


def render_ao(ao):
    """상시 러너 한 조각(같은 줄에 붙인다 — 상태 메시지 7줄 상한 유지)."""
    if not ao.get("on"):
        return ""
    c = ao.get("counters") or {}
    return (" · 상시 동결 %s/만기 %s/기권 %s%s"
            % (c.get("frozen", 0), c.get("matured", 0), c.get("blocked", 0),
               "" if ao.get("minutes_since_freeze") is None
               else " (%s분 전)" % int(ao["minutes_since_freeze"])))


def render_event(ev):
    import html
    body = "\n".join("· " + x for x in ev["lines"])
    return html.escape("%s %s\n%s" % (TITLE, ev["kind_label"], body), quote=False)


# ---------------------------------------------------------------- send
class Sender:
    def __init__(self, state_dir=None, dry_run=False):
        self.state = Path(state_dir) if state_dir else Path(STATE)
        self.dry_run = dry_run
        self.sent_path = self.state / "sent_keys.json"
        self.sent = set(read_json(self.sent_path, []) or [])
        self.tg = None
        self.reason = None
        if not dry_run:
            try:
                sys.path.insert(0, str(RESEARCH))
                from telegram_reporter import Telegram  # noqa: WPS433
                self.tg = Telegram(ledger_path=str(self.state / "delivery.jsonl"))
                self.reason = None if self.tg.ready else (self.tg.reason or "설정 없음")
            except Exception as exc:  # noqa: BLE001
                self.reason = "텔레그램 모듈 오류: %s" % type(exc).__name__

    def already(self, key):
        return key in self.sent

    def send(self, key, text, force=False, kind="status"):
        rec = {"at": iso(), "key": key, "kind": kind, "title": TITLE,
               "text_sha256": sha(text), "text_len": len(text)}
        if self.already(key) and not force:
            rec.update({"ok": False, "duplicate": True, "error": "중복키 — 보내지 않음"})
            append_jsonl(self.state / "sends.jsonl", rec)
            return rec
        if self.dry_run:
            rec.update({"ok": False, "dry_run": True, "http_status": None, "message_id": None})
            append_jsonl(self.state / "sends.jsonl", rec)
            return rec
        if self.tg is None or not self.tg.ready:
            rec.update({"ok": False, "error": self.reason or "설정 없음"})
            append_jsonl(self.state / "sends.jsonl", rec)
            return rec
        ok = bool(self.tg.send(text))
        last = {}
        for line in read_jsonl(self.state / "delivery.jsonl", limit=1):
            last = line
        if not last and isinstance(getattr(self.tg, "last", None), dict):
            # 모의 발송(TG_MOCK_DIR)은 실제 원장을 건드리지 않으므로 모의 결과를 쓴다.
            last = dict(self.tg.last)
        rec.update({"ok": ok, "http_status": last.get("http_status"),
                    "message_id": last.get("message_id"),
                    "mock": bool(last.get("mock")),
                    "sent_at": last.get("sent_at") or iso(),
                    "terminal_received": "unmeasured", "user_read": "unmeasured",
                    "error": None if ok else (self.tg.reason or "발송 실패")})
        if ok:
            self.sent.add(key)
            write_json(self.sent_path, sorted(self.sent)[-2000:])
        append_jsonl(self.state / "sends.jsonl", rec)
        return rec


def send_status(sender, engine, fullauto, outbox, force=False, reason="3시간"):
    text = render_status(engine, fullauto, outbox)
    rec = sender.send(status_key(), text, force=force, kind="status")
    rec["reason"] = reason
    return text, rec


# ---------------------------------------------------------------- tick
def collect_all(prev):
    engine = collect_engine(prev)
    if engine.get("available"):
        sched = scan_scheduler()
        engine["engine_scheduled_by"] = sched.get("engine_scheduled_by") or []
        engine["next_run"] = (sched.get("next_run_at") or [None])[0] if sched.get("next_run_at") else None
        if not engine["engine_scheduled_by"]:
            engine["stagnation_cause"] = "ENGINE_V2 정기 예약 없음(수동 실행) — 새 예약 금지 조건"
        elif engine.get("stagnant"):
            engine["stagnation_cause"] = "예약은 있으나 신규 기록 없음(%s)" % ",".join(engine["engine_scheduled_by"][:2])
    fullauto = collect_fullauto()
    outbox = collect_outbox()
    evidence = collect_evidence(prev)
    engine["evidence"] = {"counts": evidence.get("counts") or {}}
    engine["last_telegram"] = last_telegram_receipt()
    return engine, fullauto, outbox, evidence


def tick(quiet=False, dry_run=False, force_status=False, reason="3시간"):
    STATE.mkdir(parents=True, exist_ok=True)
    lock_f = open(LOCK, "a")
    try:
        try:
            fcntl.flock(lock_f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return {"ok": True, "skipped": "다른 회차 실행 중(lock)"}
        prev = read_json(LAST_TICK, {}) or {}
        engine, fullauto, outbox, evidence = collect_all(prev)
        heartbeat = {
            "at": iso(),
            "engine": {k: engine.get(k) for k in
                       ("available", "n_frozen", "n_maturity", "n_seal_late", "n_executor_timeout",
                        "last_record_kst", "last_record_age_min", "checkpoints",
                        "fresh_evidence", "stagnation_streak", "stagnant", "stagnation_cause",
                        "next_run")},
            "fullauto": fullauto,
            "outbox": {k: outbox.get(k) for k in ("ok", "rows", "last_id", "stale")},
        }
        append_jsonl(HEARTBEAT, heartbeat)

        sender = Sender(dry_run=dry_run)
        events = build_events(engine, fullauto, prev, evidence)
        sent = []
        for ev in events:
            label = {"engine_started": "엔진 가동", "maturity_gain": "성과",
                     "seal_late": "장애", "executor_timeout": "장애",
                     "maturity_refused": "장애", "stagnation": "정체",
                     "recovery": "복구", "fullauto_failed": "장애"}.get(ev["kind"], ev["kind"])
            ev["kind_label"] = label
            rec = sender.send(ev["key"], render_event(ev), kind=ev["kind"])
            sent.append({"key": ev["key"], "kind": ev["kind"], "ok": rec.get("ok"),
                         "duplicate": rec.get("duplicate", False)})

        status_text = None
        status_rec = None
        last_status_at = prev.get("last_status_at")
        due = True
        if last_status_at:
            age = _age_min(last_status_at)
            due = age is None or age >= STATUS_MIN_GAP_S / 60.0
        if force_status or due:
            status_text, status_rec = send_status(sender, engine, fullauto, outbox,
                                                  force=force_status, reason=reason)
        rec = {
            "at": iso(), "engine": heartbeat["engine"], "fullauto": fullauto,
            "outbox": heartbeat["outbox"], "events": sent,
            "status_sent": bool(status_rec and status_rec.get("ok")),
            "status_duplicate": bool(status_rec and status_rec.get("duplicate")),
            "status_due": due, "dry_run": dry_run,
        }
        append_jsonl(TICKS, rec)
        write_json(LAST_TICK, {
            "at": iso(),
            "engine_hashes": (engine.get("ledger_hashes") or [])[-400:],
            "engine_ckpt_files": (engine.get("ckpt_files") or [])[-200:],
            "engine_last_record_kst": engine.get("last_record_kst"),
            "stagnation_streak": engine.get("stagnation_streak", 0),
            "stagnant": bool(engine.get("stagnant")),
            "fullauto": {"tasks": fullauto.get("tasks") or {}},
            "evidence_seen_at": evidence.get("seen_at"),
            "last_status_at": (status_rec.get("sent_at") or status_rec.get("at"))
            if (status_rec and status_rec.get("ok")) else last_status_at,
        })
        if not quiet:
            if status_text:
                print(status_text)
            print(json.dumps({"events": sent, "status": status_rec and
                              {k: status_rec.get(k) for k in ("ok", "duplicate", "http_status",
                                                              "message_id", "error")}},
                             ensure_ascii=False))
        return {"ok": True, "rec": rec, "status_text": status_text, "status": status_rec}
    except Exception as exc:  # noqa: BLE001 — check.sh 를 절대 죽이지 않는다
        try:
            append_jsonl(TICKS, {"at": iso(), "error": "%s: %s" % (type(exc).__name__, exc)})
        except Exception:
            pass
        if not quiet:
            print(json.dumps({"ok": False, "error": "%s: %s" % (type(exc).__name__, exc)},
                             ensure_ascii=False))
        return {"ok": False, "error": str(exc)}
    finally:
        try:
            fcntl.flock(lock_f, fcntl.LOCK_UN)
        finally:
            lock_f.close()


# ---------------------------------------------------------------- selftest
def selftest():
    """격리 임시폴더 + 모의 텔레그램(TG_MOCK_DIR). 운영 상태·원장을 건드리지 않는다."""
    global STATE, HEARTBEAT, TICKS, SENDS, SENT_KEYS, LAST_TICK, DELIVERY, OUTBOX_CACHE, LOCK
    global ENGINE_LEDGER, ENGINE_STATE, FULLAUTO, SCHED_CACHE
    global ALWAYS_ON_LEDGER, ALWAYS_ON_SUMMARY, ALWAYS_ON_WINDOWS, EVIDENCE_OUTBOX

    tmp = Path(tempfile.mkdtemp(prefix="mars_selftest_"))
    old = dict(STATE=STATE, HEARTBEAT=HEARTBEAT, TICKS=TICKS, SENDS=SENDS, SENT_KEYS=SENT_KEYS,
               LAST_TICK=LAST_TICK, DELIVERY=DELIVERY, OUTBOX_CACHE=OUTBOX_CACHE, LOCK=LOCK,
               ENGINE_LEDGER=ENGINE_LEDGER, ENGINE_STATE=ENGINE_STATE, FULLAUTO=FULLAUTO,
               SCHED_CACHE=SCHED_CACHE, ALWAYS_ON_LEDGER=ALWAYS_ON_LEDGER,
               ALWAYS_ON_SUMMARY=ALWAYS_ON_SUMMARY, ALWAYS_ON_WINDOWS=ALWAYS_ON_WINDOWS,
               EVIDENCE_OUTBOX=EVIDENCE_OUTBOX)
    checks = []

    def ck(name, cond, detail=""):
        checks.append({"name": name, "ok": bool(cond), "detail": detail})

    try:
        STATE = tmp / "state"
        STATE.mkdir(parents=True)
        HEARTBEAT = STATE / "heartbeat.jsonl"
        TICKS = STATE / "ticks.jsonl"
        SENDS = STATE / "sends.jsonl"
        SENT_KEYS = STATE / "sent_keys.json"
        LAST_TICK = STATE / "last_tick.json"
        DELIVERY = STATE / "delivery.jsonl"
        OUTBOX_CACHE = STATE / "outbox_cache.json"
        LOCK = STATE / "monitor.lock"
        SCHED_CACHE = STATE / "scheduler_scan.json"
        ENGINE_LEDGER = tmp / "engine_ledger.jsonl"
        ENGINE_STATE = tmp / "engine_state"
        ENGINE_STATE.mkdir()
        ALWAYS_ON_LEDGER = tmp / "ao_ledger.jsonl"
        ALWAYS_ON_SUMMARY = tmp / "ao_summary.json"
        ALWAYS_ON_WINDOWS = tmp / "ao_windows"
        EVIDENCE_OUTBOX = tmp / "evidence_outbox.jsonl"
        FULLAUTO = tmp / "fullauto"
        FULLAUTO.mkdir()

        # 1) 상태 수집: 빈 원장
        e = collect_engine({})
        ck("empty_engine_unavailable", e.get("available") is False)

        # 2) 엔진 원장 3건: 동결·만기(양수 성과)·지연
        recs = [
            {"kind": "FREEZE_ATTEMPT", "status": "FROZEN", "decision_ts": 1796536800,
             "decision_kst": "2026-12-06T15:00:00+09:00", "record_hash": "h1",
             "n_eligible": 57, "n_liq_cohort": 25, "n_blocked": 250},
            {"kind": "MATURITY", "decision_ts": 1796536800, "decision_kst": "2026-12-06T15:00:00+09:00",
             "record_hash": "h2", "pool_eligible": 57,
             "pool_summary": {"known": 16, "hit_rate_known": 0.0625, "mean_net_barrier": 0.012}},
            {"kind": "SEAL_LATE", "decision_ts": 1796537400, "decision_kst": "2026-12-06T15:10:00+09:00",
             "record_hash": "h3"},
        ]
        with open(ENGINE_LEDGER, "w", encoding="utf-8") as f:
            for r in recs:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
        (ENGINE_STATE / "1796536800.json").write_text("{}", encoding="utf-8")
        e = collect_engine({})
        ck("engine_available", e["available"])
        ck("engine_counts", e["n_frozen"] == 1 and e["n_maturity"] == 1 and e["n_seal_late"] == 1, e["status"])
        ck("engine_new_all_first", len(e["new_record_hashes"]) == 3, e["new_record_hashes"])

        # 3) 이벤트: 첫 관측에서는 과거 원장 재발송 금지, 두 번째 관측부터 신규 사건만
        evs_first = build_events(e, {}, {})
        ck("event_first_obs_silent", len(evs_first) == 0, [x["kind"] for x in evs_first])
        evs = build_events(e, {}, {"engine_hashes": ["old"], "engine_ckpt_files": []})
        kinds = {x["kind"] for x in evs}
        ck("event_gain", "maturity_gain" in kinds, sorted(kinds))
        ck("event_seal_late", "seal_late" in kinds, sorted(kinds))

        # 4) 정체: 같은 원장으로 2회 더 → streak 2
        prev = {"engine_hashes": e["ledger_hashes"], "engine_ckpt_files": e["ckpt_files"],
                "stagnation_streak": 0}
        e1 = collect_engine(prev)
        prev2 = {"engine_hashes": e1["ledger_hashes"], "engine_ckpt_files": e1["ckpt_files"],
                 "stagnation_streak": e1["stagnation_streak"]}
        e2 = collect_engine(prev2)
        ck("stagnation_streak", e2["stagnation_streak"] == 2, e2["stagnation_streak"])
        ck("stagnation_flag", e2["stagnant"])
        evs2 = build_events(e2, {}, {"stagnation_streak": 1})
        ck("event_stagnation", any(x["kind"] == "stagnation" for x in evs2))

        # 5) 복구: 새 기록이 생기면 streak 0 + recovery
        with open(ENGINE_LEDGER, "a", encoding="utf-8") as f:
            f.write(json.dumps({"kind": "FREEZE_ATTEMPT", "status": "FROZEN",
                                "decision_kst": "2026-12-06T16:00:00+09:00", "record_hash": "h4",
                                "n_eligible": 50}, ensure_ascii=False) + "\n")
        e3 = collect_engine({"engine_hashes": e2["ledger_hashes"], "engine_ckpt_files": e2["ckpt_files"],
                             "stagnation_streak": 2})
        ck("recovery_streak_zero", e3["stagnation_streak"] == 0)
        evs3 = build_events(e3, {}, {"stagnation_streak": 2, "stagnant": True})
        ck("event_recovery", any(x["kind"] == "recovery" for x in evs3), [x["kind"] for x in evs3])

        # 6) 상태 메시지: 제목·줄수(<=7)·비밀 없음
        # A150 검증알림 수신·전달·중복방지
        with open(EVIDENCE_OUTBOX, "w", encoding="utf-8") as f:
            for k, lab in (("RESEARCH_STALL", "연구 정체"), ("NEW_GRADE", "검증 성과")):
                f.write(json.dumps({"key": "k-" + k, "kind": k, "severity": "info", "at": iso(),
                                    "lines": [lab + " 시험"]}, ensure_ascii=False) + "\n")
        evd = collect_evidence({})
        ck("evidence_read", len(evd.get("new") or []) == 2, str(evd.get("counts")))
        e4 = dict(e3)
        e4["evidence"] = {"counts": evd.get("counts") or {}}
        ev4 = build_events(e4, {}, {"engine_hashes": ["x"]}, evd)
        ck("evidence_events", any(str(x.get("kind", "")).startswith("evidence_") for x in ev4),
           str([x.get("kind") for x in ev4]))
        evd2 = collect_evidence({"evidence_seen_at": iso()})
        ck("evidence_no_redelivery", not (evd2.get("new") or []), str(evd2.get("new")))
        e4["last_telegram"] = {"message_id": "3623", "at": "2026-12-06T19:26:48+09:00",
                               "terminal_received": "unmeasured"}
        t4 = render_status(e4, {"tasks": {"REPORTED": 3, "BLOCKED": 1}, "tasks_total": 4,
                                "outbox_queued": 0}, {"ok": True, "rows": 153, "last_id": "x"})
        ck("status_evidence_line", "검증알림" in t4 and "3623" in t4, t4)
        text = render_status(e3, {"tasks": {"REPORTED": 3, "BLOCKED": 1}, "tasks_total": 4,
                                  "last_cycle": {"status": "ok"}}, {"ok": True, "rows": 147,
                                                                   "last_id": "PICKLE-ACK"})
        ck("status_title", text.splitlines()[0].startswith(TITLE))
        ck("status_lines_le7", len(text.splitlines()) <= 7, len(text.splitlines()))
        ck("status_no_token_like", not re.search(r"\d{8,}:[A-Za-z0-9_-]{20,}", text))

        # 7) 중복 방지 + 모의 발송
        mock = tmp / "mock"
        os.environ["TG_MOCK_DIR"] = str(mock)
        s = Sender(dry_run=False)
        r1 = s.send("mars:status:test-1", "hello", kind="status")
        r2 = s.send("mars:status:test-1", "hello", kind="status")
        ck("send_first_ok", r1.get("ok") is True, r1)
        ck("send_second_duplicate", r2.get("duplicate") is True, r2)
        ck("send_message_id", bool(r1.get("message_id")), r1.get("message_id"))
        ck("send_unmeasured", r1.get("terminal_received") == "unmeasured")
        r3 = s.send("mars:status:test-1", "hello", force=True)
        ck("send_force_resends", r3.get("ok") is True and not r3.get("duplicate"))

        # 8) tick 1회: 상태 1건 발송, 두 번째 tick 은 중복으로 안 보냄
        shutil.rmtree(mock, ignore_errors=True)
        write_json(OUTBOX_CACHE, {"at": iso(), "ok": True, "rows": 147, "last_id": "TEST"})
        res1 = tick(quiet=True, reason="selftest")
        n_after1 = len(read_jsonl(SENDS))
        res2 = tick(quiet=True, reason="selftest")
        n_after2 = len(read_jsonl(SENDS))
        ck("tick_ok", res1.get("ok") is True, res1.get("error"))
        ck("tick_status_sent", bool(res1.get("status") and res1["status"].get("ok")),
           res1.get("status"))
        ck("tick_second_no_dup", res2.get("status") is None or
           bool(res2["status"].get("duplicate") or res2["status"].get("ok") is False),
           (res2.get("status") or {}).get("duplicate"))
        ck("tick_no_error_line", all("error" not in r for r in read_jsonl(TICKS)))
        ck("heartbeat_written", len(read_jsonl(HEARTBEAT)) >= 2)
        ck("sends_written", n_after2 >= n_after1)

        # 9) outbox 실패 시 캐시 유지(네트워크 없이)
        write_json(OUTBOX_CACHE, {"at": iso(), "ok": True, "rows": 147, "last_id": "X"})
        o = collect_outbox()
        ck("outbox_cache_used", o.get("rows") == 147)
    finally:
        for k, v in old.items():
            globals()[k] = v
        os.environ.pop("TG_MOCK_DIR", None)
        shutil.rmtree(tmp, ignore_errors=True)

    ok = all(c["ok"] for c in checks)
    print(json.dumps({"ok": ok, "checks": checks}, ensure_ascii=False, indent=1))
    return 0 if ok else 1


# ---------------------------------------------------------------- CLI
def main(argv):
    ap = argparse.ArgumentParser(prog="mars_monitor")
    sub = ap.add_subparsers(dest="cmd")
    p = sub.add_parser("tick")
    p.add_argument("--quiet", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--force-status", action="store_true")
    p.add_argument("--reason", default="3시간")
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("status")
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("send-status")
    p.add_argument("--force", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--reason", default="수동")
    sub.add_parser("selftest")
    a = ap.parse_args(argv[1:])
    if a.cmd == "selftest":
        return selftest()
    if a.cmd == "status":
        prev = read_json(LAST_TICK, {}) or {}
        engine, fullauto, outbox, _evidence = collect_all(prev)
        text = render_status(engine, fullauto, outbox)
        print(json.dumps({"engine": engine, "fullauto": fullauto, "outbox": outbox,
                          "message": text}, ensure_ascii=False, indent=1))
        return 0
    if a.cmd == "send-status":
        prev = read_json(LAST_TICK, {}) or {}
        engine, fullauto, outbox, _evidence = collect_all(prev)
        s = Sender(dry_run=a.dry_run)
        text, rec = send_status(s, engine, fullauto, outbox, force=a.force, reason=a.reason)
        print(text)
        print(json.dumps(rec, ensure_ascii=False))
        return 0 if rec.get("ok") else 1
    res = tick(quiet=getattr(a, "quiet", False), dry_run=getattr(a, "dry_run", False),
               force_status=getattr(a, "force_status", False),
               reason=getattr(a, "reason", "3시간"))
    return 0 if res.get("ok") else 0   # check.sh 를 절대 깨지 않는다


if __name__ == "__main__":
    sys.exit(main(sys.argv))
