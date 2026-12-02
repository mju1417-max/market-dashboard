#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/forecast_ledger.py — 판단 시점 예측값의 **변경 불가능(append-only) 원장**.

왜 필요한가
  `exp_rise_pct`(예상 상승률)·`pred_prob`(상승 예측 확률)가 텔레그램 본문에 찍힌다는 것만으로는
  예측 정확도가 검증되지 않는다. ① 발송 뒤 값이 다시 계산되거나 덮어써지면 "그때 무엇을 예측했나"를
  사후에 바꿀 수 있고, ② 원장에 예측값이 남아 있어도 실제 결과와 대조하는 평가가 없으면 맞았는지
  알 수 없다. 이 모듈은 ①을 막는다 — **판단 시점 값 + 해시 사슬**로 고정하고, 평가는
  `research/forecast_eval.py` 가 이 원장만 읽어서 한다.

원장 파일
  research/state/forecast_immutable_ledger.jsonl   (한 줄 = 한 예측, UTF-8 JSON)
  research/state/forecast_immutable_ledger.head.json (마지막 seq·해시·건수 — 꼬리 삭제 탐지용)

변경 불가능의 의미(실측 가능한 범위)
  · **append-only**: 이 모듈은 파일을 `"a"` 로만 연다. 기존 줄을 고치거나 지우는 코드 경로가 없다.
  · **해시 사슬**: 각 줄의 `record_hash = sha256(canonical(payload) + prev_hash)`.
    한 줄이라도 값이 바뀌면 그 줄과 이후 모든 줄의 사슬이 깨진다(`--verify` 가 위치를 알려준다).
  · **head 파일**: 마지막 seq·건수·해시를 따로 남겨 **꼬리 잘라내기**(마지막 줄 삭제)도 잡는다.
  · 파일 자체를 통째로 다시 쓰는 것은 막지 못한다(호스트 파일시스템 권한 밖). 그래서
    `--verify --against-head` 를 04시 보고·감사 동기화에서 돌리고, 사슬 머리 해시를 외부
    (감사 아카이브·보고서)에 남겨 대조한다. 이 한계는 `REPRO_SPEC.md`/보고서에도 적는다.

기록되는 값(스키마 v1)
  rec_id · event_key · market · symbol · strategy · model_version · stage · tier
  decision_ts(판단 시각) · horizon_sec(평가 지평)
  exp_rise_pct(예상 상승률 %) · exp_rise_state(measured/estimated/unmeasured) · exp_rise_scope
  pred_prob(상승 예측 확률) · pred_prob_n · pred_prob_ci_low
  eta_min(목표/고점 도달 예상 시간) · eta_state · target_pct · stop_pct · cost_bp · base_px
  send_state · source(어느 원장에서 왔나) · source_ref · origin(live_hook/backfill)
  seq · prev_hash · record_hash · schema

연결(훅)
  `research/rec_surge_alert.py` 의 `[급등 전조]` 판단 직후 `hook_precursor(...)` 를 호출한다.
  훅은 **절대 예외를 올리지 않는다** — 원장 쓰기 실패가 발송·원장(rec_live.db) 기록을 깨뜨리면
  안 되므로, 실패는 `research/state/forecast_ledger_errors.jsonl` 에만 남기고 발송은 그대로 진행한다.

기존 기록 백필
  `--backfill` 은 `scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db` 를 **읽기 전용**으로 열어
  ① `surge_event.detail_json.alert` 의 발송 스냅숏(발송 시점에 고정된 값)을 먼저, ② 같은 rec_id 가
  없는 `judgment_record.exp_rise_pct` 를 뒤에 넣는다. 같은 rec_id·단계·지평은 한 번만 들어간다(멱등).

사용
  python3 research/forecast_ledger.py --verify
  python3 research/forecast_ledger.py --stats
  python3 research/forecast_ledger.py --import-spool         # 발송 회차 스풀(live_hook) 정본 병합
  python3 research/forecast_ledger.py --backfill            # 기존 rec_live.db 기록분 편입
  python3 research/forecast_ledger.py --backfill --dry-run  # 무엇이 들어갈지만 계산
  python3 research/forecast_ledger.py --selftest            # 네트워크·실데이터 0
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

WS = "/workspace"
STATE_DIR = os.path.join(WS, "research", "state")
LEDGER_PATH = os.path.join(STATE_DIR, "forecast_immutable_ledger.jsonl")
HEAD_PATH = os.path.join(STATE_DIR, "forecast_immutable_ledger.head.json")
ERROR_PATH = os.path.join(STATE_DIR, "forecast_ledger_errors.jsonl")
REC_DB = os.path.join(WS, "scheduled-actions", "🚀-실시간-추천-발송-연결", "state", "rec_live.db")
# 예약 check 샌드박스는 자기 state/ 밖이 읽기 전용이라, 발송 회차의 실시간 훅은 **그 액션 state/**에
#   같은 형식(append-only + 해시 사슬)의 스풀 원장을 쓴다. 이 경로를 정본 원장으로 합쳐 넣는다.
SPOOL_PATH = os.path.join(WS, "scheduled-actions", "🚀-실시간-추천-발송-연결", "state",
                          "forecast_immutable_ledger.jsonl")
SCHEMA = "forecast_immutable_ledger/v1"
KST = timezone(timedelta(hours=9))

# 해시에 들어가는 필드 순서를 고정한다(필드 추가는 schema v2 로만).
PAYLOAD_FIELDS = (
    "schema", "seq", "forecast_id", "recorded_at", "origin",
    "rec_id", "event_key", "market", "symbol", "symbol_name", "strategy", "model_version",
    "stage", "tier", "decision_ts", "horizon_sec",
    "exp_rise_pct", "exp_rise_state", "exp_rise_scope", "exp_rise_strategy_pct",
    "pred_prob", "pred_prob_n", "pred_prob_ci_low",
    "eta_min", "eta_state", "target_pct", "stop_pct", "cost_bp", "base_px",
    "send_state", "source", "source_ref",
)


# ---------------------------------------------------------------- helpers
def default_paths(path=None, head_path=None):
    """원장 경로 해석 — 환경변수 override 를 먼저 본다(회귀 테스트가 실제 원장을 오염시키지 않게).

    FORECAST_LEDGER_PATH 를 지정하면 head 도 같은 이름 + `.head.json` 을 쓴다.
    """
    env_p = os.environ.get("FORECAST_LEDGER_PATH")
    p = path or env_p or LEDGER_PATH
    if head_path:
        h = head_path
    elif os.path.abspath(p) == os.path.abspath(LEDGER_PATH):
        h = HEAD_PATH                      # 운영 기본 경로만 별도 head 파일을 쓴다
    else:
        h = p + ".head.json"
    return p, h


def now_iso(ts=None):
    return datetime.fromtimestamp(ts if ts is not None else time.time(), KST).strftime("%Y-%m-%dT%H:%M:%S")


def _num(v):
    """JSON 으로 안전한 수 — bool 은 숫자로 바꾸지 않고, NaN/Inf 는 None."""
    if v is None or isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        if isinstance(v, float) and (v != v or v in (float("inf"), float("-inf"))):
            return None
        return v
    return v


def canonical(obj) -> bytes:
    """해시 대상 정규화 — 키 정렬 + 공백 제거 + UTF-8. 같은 값이면 언제나 같은 바이트."""
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def forecast_id(rec_id, stage="precursor", horizon_sec=None) -> str:
    """한 판단(rec_id)의 한 단계·지평 = 원장 1행. 같은 판단이 두 번 들어가지 않게 하는 키."""
    raw = "%s|%s|%s" % (rec_id, stage or "-", "" if horizon_sec is None else int(horizon_sec))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def record_hash(payload, prev_hash) -> str:
    return hashlib.sha256(prev_hash.encode("utf-8") + b"\n" + canonical(payload)).hexdigest()


def _payload(row) -> dict:
    """해시 대상만 뽑는다(부가 필드는 payload 에 없으면 None)."""
    return {k: row.get(k) for k in PAYLOAD_FIELDS}


# ---------------------------------------------------------------- read
def iter_records(path=LEDGER_PATH):
    try:
        with open(path, encoding="utf-8") as f:
            for i, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    yield i, json.loads(line)
                except Exception as exc:  # 깨진 줄도 세어서 검증에서 잡는다
                    yield i, {"_broken": "%s:%s" % (type(exc).__name__, exc)}
    except FileNotFoundError:
        return


def load_ids(path=LEDGER_PATH) -> set:
    return {r.get("forecast_id") for _, r in iter_records(path) if r.get("forecast_id")}


def head_state(path=LEDGER_PATH, head_path=HEAD_PATH):
    last, n = None, 0
    for _, r in iter_records(path):
        n += 1
        last = r
    return {"count": n, "seq": (last or {}).get("seq"), "record_hash": (last or {}).get("record_hash"),
            "forecast_id": (last or {}).get("forecast_id")}


def verify_chain(path=None, head_path=None, check_head=True) -> dict:
    """사슬 검증 — 값 변조(그 줄·이후 사슬 깨짐)와 꼬리 삭제(head 불일치)를 모두 본다."""
    path, head_path = default_paths(path, head_path)
    prev = "GENESIS"
    n = 0
    errors = []
    last = None
    for line_no, rec in iter_records(path):
        n += 1
        if "_broken" in rec:
            errors.append({"line": line_no, "kind": "unparsable", "detail": rec["_broken"]})
            prev = "BROKEN"
            continue
        payload = _payload(rec)
        if rec.get("seq") != n:
            errors.append({"line": line_no, "kind": "seq_gap", "expected": n, "found": rec.get("seq")})
        if rec.get("prev_hash") != prev:
            errors.append({"line": line_no, "kind": "prev_hash_mismatch", "found": rec.get("prev_hash")})
        want = record_hash(payload, prev)
        if rec.get("record_hash") != want:
            errors.append({"line": line_no, "kind": "record_hash_mismatch",
                           "forecast_id": rec.get("forecast_id")})
        prev = rec.get("record_hash") or "MISSING"
        last = rec
    out = {"ok": not errors, "count": n, "last_seq": (last or {}).get("seq"),
           "last_hash": (last or {}).get("record_hash"), "errors": errors[:50],
           "error_count": len(errors), "path": path}
    if n == 0:
        out.update(ok=True, note="원장 없음/빈 원장")
        return out
    if check_head and os.path.exists(head_path):
        try:
            with open(head_path, encoding="utf-8") as f:
                head = json.load(f)
        except Exception as exc:
            head = {"_error": "%s:%s" % (type(exc).__name__, exc)}
        mism = []
        if "_error" in head:
            mism.append("head_unreadable: %s" % head["_error"])
        else:
            if head.get("count") not in (None, n):
                mism.append("count head=%s ledger=%s(꼬리 삭제/추가 의심)" % (head.get("count"), n))
            if head.get("record_hash") not in (None, out["last_hash"]):
                mism.append("record_hash head=%s… ledger=%s…" % (str(head.get("record_hash"))[:12],
                                                                str(out["last_hash"])[:12]))
        if mism:
            out["head_mismatch"] = mism
            out["ok"] = False
    return out


# ---------------------------------------------------------------- write
@contextlib.contextmanager
def _write_lock(head_path):
    """동시 실행(라운드 겹침) 시 seq·head 가 섞이지 않게 프로세스 간 잠금. 실패해도 진행한다."""
    lock = head_path + ".lock"
    fh = None
    try:
        os.makedirs(os.path.dirname(lock), exist_ok=True)
        fh = open(lock, "a+")
        try:
            import fcntl
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        except Exception:
            pass
        yield
    finally:
        if fh is not None:
            try:
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except Exception:
                pass
            fh.close()


def _append_rows(rows, path=None, head_path=None):
    """rows 를 파일 끝에 덧붙이고 head 를 갱신한다. 반환: (추가 건수, 마지막 seq)."""
    path, head_path = default_paths(path, head_path)
    if not rows:
        return 0, head_state(path)["seq"]
    with _write_lock(head_path):
        return _append_rows_locked(rows, path, head_path)


def _append_rows_locked(rows, path, head_path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    st = head_state(path, head_path)
    prev = st["record_hash"] or "GENESIS"
    seq = int(st["seq"] or 0)
    if st["count"] and prev == "GENESIS":
        # 마지막 줄이 깨져 해시를 못 읽는 경우 — 덮어쓰지 않고 멈춘다(사람이 확인해야 한다).
        raise RuntimeError("원장 꼬리 해시를 읽을 수 없음 — 수동 확인 필요(%s)" % path)
    written = 0
    with open(path, "a", encoding="utf-8") as f:
        for row in rows:
            seq += 1
            payload = _payload(dict(row, seq=seq, schema=SCHEMA))
            payload["prev_hash"] = prev
            payload["record_hash"] = record_hash({k: v for k, v in payload.items()
                                                  if k not in ("prev_hash", "record_hash")}, prev)
            f.write(json.dumps(payload, ensure_ascii=False) + "\n")
            prev = payload["record_hash"]
            written += 1
        f.flush()
        os.fsync(f.fileno())
    tmp = head_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"schema": SCHEMA, "count": st["count"] + written, "seq": seq,
                   "record_hash": prev, "updated_at": now_iso()}, f, ensure_ascii=False)
    os.replace(tmp, head_path)
    return written, seq


def build_record(*, rec_id, market=None, symbol=None, symbol_name=None, strategy=None,
                 model_version=None, stage="precursor", tier=None, decision_ts=None,
                 horizon_sec=None, exp_rise_pct=None, exp_rise_state=None, exp_rise_scope=None,
                 exp_rise_strategy_pct=None, pred_prob=None, pred_prob_n=None, pred_prob_ci_low=None,
                 eta_min=None, eta_state=None, target_pct=None, stop_pct=None, cost_bp=None,
                 base_px=None, send_state=None, source=None, source_ref=None, origin="live_hook",
                 event_key=None, recorded_at=None) -> dict:
    """원장 1행(seq·해시 제외). 값이 없으면 None 으로 두고 '미측정'으로 읽는다 — 0 으로 채우지 않는다."""
    return {
        "schema": SCHEMA, "forecast_id": forecast_id(rec_id, stage, horizon_sec),
        "recorded_at": recorded_at or now_iso(), "origin": origin,
        "rec_id": rec_id, "event_key": event_key, "market": market, "symbol": symbol,
        "symbol_name": symbol_name, "strategy": strategy, "model_version": model_version,
        "stage": stage, "tier": tier, "decision_ts": (int(decision_ts) if decision_ts else None),
        "horizon_sec": (int(horizon_sec) if horizon_sec else None),
        "exp_rise_pct": _num(exp_rise_pct),
        "exp_rise_state": exp_rise_state or ("estimated" if exp_rise_pct is not None else "unmeasured"),
        "exp_rise_scope": exp_rise_scope, "exp_rise_strategy_pct": _num(exp_rise_strategy_pct),
        "pred_prob": _num(pred_prob), "pred_prob_n": pred_prob_n, "pred_prob_ci_low": _num(pred_prob_ci_low),
        "eta_min": _num(eta_min), "eta_state": eta_state or ("measured" if eta_min is not None else "unmeasured"),
        "target_pct": _num(target_pct), "stop_pct": _num(stop_pct), "cost_bp": _num(cost_bp),
        "base_px": _num(base_px), "send_state": send_state, "source": source, "source_ref": source_ref,
    }


def record(row, path=None, head_path=None):
    """1행 추가(이미 있는 forecast_id 면 건너뛴다). 반환: True(추가)/False(중복)."""
    path, head_path = default_paths(path, head_path)
    if row.get("forecast_id") in load_ids(path):
        return False
    n, _ = _append_rows([row], path, head_path)
    return n > 0


def record_many(rows, path=None, head_path=None):
    path, head_path = default_paths(path, head_path)
    have = load_ids(path)
    fresh, dup = [], 0
    for r in rows:
        fid = r.get("forecast_id")
        if not fid:
            r = dict(r)
            r["forecast_id"] = forecast_id(r.get("rec_id"), r.get("stage"), r.get("horizon_sec"))
            fid = r["forecast_id"]
        if fid in have:
            dup += 1
            continue
        have.add(fid)
        fresh.append(r)
    n, _ = _append_rows(fresh, path, head_path)
    return {"added": n, "duplicate": dup}


def log_error(where, exc, extra=None):
    """훅 실패는 예외를 올리지 않고 여기에만 남긴다(발송·rec_live.db 기록 보호)."""
    path = os.environ.get("FORECAST_LEDGER_ERROR_PATH") or ERROR_PATH
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps({"at": now_iso(), "where": where,
                                "error": "%s:%s" % (type(exc).__name__, exc),
                                "extra": extra or {}}, ensure_ascii=False) + "\n")
    except Exception:
        pass


# ---------------------------------------------------------------- hook
def hook_precursor(alert, *, rec_id, market=None, symbol=None, symbol_name=None, strategy=None,
                   decision_ts=None, event_key=None, send_state=None, tier=None,
                   path=None, head_path=None):
    """rec_surge_alert `[급등 전조]` 판단 직후 호출되는 훅.

    `alert` 는 발송 시점 스냅숏(surge_event.detail_json.alert) — 본문에 적은 값 그대로다.
    어떤 경우에도 예외를 올리지 않는다(발송 로직 무영향).
    """
    try:
        alert = alert or {}
        cond = alert.get("cond") or {}
        eta = cond.get("eta_min")
        if eta is None:
            # `eta_range`(텍스트 범위)는 수치가 아니다 — 원장에는 수치만 넣고 없으면 미측정.
            eta = None
        exp_rise = alert.get("exp_rise_pct")
        exp_state = alert.get("exp_rise_state") or ("estimated" if exp_rise is not None else "unmeasured")
        row = build_record(
            rec_id=rec_id, market=market, symbol=symbol, symbol_name=symbol_name,
            strategy=alert.get("strategy") or strategy,
            model_version=alert.get("version"), stage="precursor", tier=tier,
            decision_ts=decision_ts or alert.get("base_ts"),
            horizon_sec=alert.get("horizon_sec"),
            exp_rise_pct=exp_rise, exp_rise_state=exp_state,
            exp_rise_scope=alert.get("exp_rise_scope"),
            exp_rise_strategy_pct=alert.get("exp_rise_strategy_pct"),
            pred_prob=alert.get("pred_prob"), pred_prob_n=alert.get("pred_prob_n"),
            pred_prob_ci_low=alert.get("pred_prob_ci_low"),
            eta_min=eta, eta_state=("measured" if eta is not None else "unmeasured"),
            target_pct=alert.get("target_pct"), stop_pct=alert.get("stop_pct"),
            cost_bp=alert.get("cost_bp"), base_px=alert.get("base_px"),
            send_state=send_state, source="rec_surge_alert.precursor",
            source_ref=event_key or rec_id, origin="live_hook", event_key=event_key)
        return record(row, path, head_path)
    except Exception as exc:  # noqa: BLE001 — 훅 실패가 발송을 깨면 안 된다
        log_error("hook_precursor", exc, {"rec_id": rec_id, "event_key": event_key})
        return None


# ---------------------------------------------------------------- backfill
def _ro_con(db_path):
    return sqlite3.connect("file:%s?mode=ro" % db_path, uri=True)


def backfill_rows(db_path=REC_DB, limit=None):
    """기존 원장(rec_live.db)에서 **발송 시점에 고정된 예측값**을 뽑아 원장 행으로 만든다.

    순서: ① `surge_event.detail_json.alert`(발송 스냅숏) → ② 같은 rec_id 에 ①이 없는
    `judgment_record.exp_rise_pct`. 같은 (rec_id·단계·지평)은 한 번만(멱등).
    DB 는 읽기 전용(mode=ro)으로만 연다.
    """
    con = _ro_con(db_path)
    con.row_factory = sqlite3.Row
    rows, seen = [], set()
    try:
        q = ("SELECT event_key, market, symbol, symbol_name, stage, tier_hint, ref_id, "
             "decision_ts, send_state, detail_json FROM ("
             " SELECT event_key, market, symbol, symbol_name, stage, NULL AS tier_hint, ref_id,"
             " decision_ts, send_state, detail_json FROM surge_event"
             " WHERE detail_json LIKE '%\"alert\"%') ORDER BY decision_ts")
        for r in con.execute(q):
            try:
                dj = json.loads(r["detail_json"] or "{}")
            except Exception:
                continue
            alert = (dj or {}).get("alert") or {}
            if not alert:
                continue
            rec_id = r["ref_id"] or (r["event_key"].split("|", 1)[1] if "|" in (r["event_key"] or "") else None)
            if not rec_id:
                continue
            fid = forecast_id(rec_id, r["stage"], alert.get("horizon_sec"))
            if fid in seen:
                continue
            seen.add(fid)
            cond = alert.get("cond") or {}
            eta = cond.get("eta_min")
            exp_rise = alert.get("exp_rise_pct")
            row = build_record(
                rec_id=rec_id, event_key=r["event_key"], market=r["market"], symbol=str(r["symbol"]),
                symbol_name=r["symbol_name"], strategy=alert.get("strategy"),
                model_version=alert.get("version"), stage=r["stage"] or "precursor",
                tier=alert.get("tier"), decision_ts=alert.get("base_ts") or r["decision_ts"],
                horizon_sec=alert.get("horizon_sec"),
                exp_rise_pct=exp_rise,
                exp_rise_state=alert.get("exp_rise_state") or ("estimated" if exp_rise is not None else "unmeasured"),
                exp_rise_scope=alert.get("exp_rise_scope"),
                exp_rise_strategy_pct=alert.get("exp_rise_strategy_pct"),
                pred_prob=alert.get("pred_prob"), pred_prob_n=alert.get("pred_prob_n"),
                pred_prob_ci_low=alert.get("pred_prob_ci_low"),
                eta_min=eta, eta_state=("measured" if eta is not None else "unmeasured"),
                target_pct=alert.get("target_pct"), stop_pct=alert.get("stop_pct"),
                cost_bp=alert.get("cost_bp"), base_px=alert.get("base_px"),
                send_state=r["send_state"], source="rec_live.db:surge_event.detail_json.alert",
                source_ref=r["event_key"], origin="backfill",
                recorded_at=now_iso())
            rows.append(row)

        q2 = ("SELECT j.rec_id, j.judged_at_ts, j.strategy_version, j.pred_version, j.exp_rise_pct,"
              " j.exp_rise_state, j.horizon_sec, j.horizon_label, j.scope,"
              " r.market, r.symbol"
              " FROM judgment_record j LEFT JOIN recommendation r ON r.rec_id=j.rec_id"
              " WHERE j.exp_rise_pct IS NOT NULL ORDER BY j.judged_at_ts")
        for r in con.execute(q2):
            rec_id = r["rec_id"]
            if any(x["rec_id"] == rec_id for x in rows):
                continue
            fid = forecast_id(rec_id, "precursor", r["horizon_sec"])
            if fid in seen:
                continue
            seen.add(fid)
            row = build_record(
                rec_id=rec_id, market=r["market"], symbol=r["symbol"],
                strategy=(r["strategy_version"] or "").split("/")[0] or None,
                model_version=r["pred_version"], stage="precursor",
                decision_ts=r["judged_at_ts"], horizon_sec=r["horizon_sec"],
                exp_rise_pct=r["exp_rise_pct"], exp_rise_state=r["exp_rise_state"] or "estimated",
                eta_min=None, eta_state="unmeasured",
                send_state=None, source="rec_live.db:judgment_record",
                source_ref=rec_id, origin="backfill", recorded_at=now_iso())
            rows.append(row)
    finally:
        con.close()
    rows.sort(key=lambda x: (x.get("decision_ts") or 0, x.get("rec_id") or ""))
    return rows[:limit] if limit else rows


def import_spool(spool_path=None, path=None, head_path=None, dry_run=False) -> dict:
    """발송 회차 스풀 원장(액션 state/) → 정본 원장 병합.

    왜 필요한가: `check.sh` 샌드박스는 자기 state/ 밖이 읽기 전용이라 실시간 훅이
    `research/state/forecast_immutable_ledger.jsonl` 에 **쓸 수 없다**(2026-12-02 실측: 정본 1,476행이
    전부 origin=backfill, live_hook 0행). 그래서 훅은 액션 state/ 에 같은 형식으로 쓰고,
    이 함수가 사슬을 검증한 뒤 **새 행만** 정본 끝에 덧붙인다(forecast_id 멱등).

    · origin 은 스풀 값을 그대로 살린다 → 실시간(live_hook)과 백필(backfill) 분리 집계가 유지된다.
    · 정본을 먼저 넣으면 백필이 같은 forecast_id 를 건너뛰므로, **스풀을 백필보다 먼저** 돌린다.
    """
    sp = spool_path or SPOOL_PATH
    path, head_path = default_paths(path, head_path)
    out = {"spool": sp, "spool_exists": os.path.exists(sp), "spool_rows": 0,
           "spool_verified": None, "added": 0, "duplicate": 0, "dest": path}
    if not out["spool_exists"]:
        out["note"] = "스풀 없음(아직 실시간 훅이 쓴 행이 없다)"
        return out
    ver = verify_chain(sp)
    out["spool_verified"] = bool(ver.get("ok"))
    out["spool_count"] = ver.get("count")
    rows = [r for _, r in iter_records(sp) if "_broken" not in r and r.get("forecast_id")]
    out["spool_rows"] = len(rows)
    if not ver.get("ok"):
        out["note"] = ("스풀 사슬 검증 실패 — 병합하지 않는다: %s"
                       % json.dumps(ver.get("errors", [])[:2], ensure_ascii=False))
        return out
    have = load_ids(path)
    fresh = []
    for r in rows:
        if r.get("forecast_id") in have or r.get("forecast_id") in {x.get("forecast_id") for x in fresh}:
            out["duplicate"] += 1
            continue
        r = dict(r)
        r.setdefault("origin", "live_hook")
        fresh.append(r)
    if dry_run:
        out["would_add"] = len(fresh)
        return out
    if fresh:
        res = record_many(fresh, path, head_path)
        out["added"] = res.get("added", 0)
        out["duplicate"] += res.get("duplicate", 0)
    out["verify"] = verify_chain(path)
    return out


# ---------------------------------------------------------------- stats / cli
def stats(path=None) -> dict:
    out = {"count": 0, "origin": {}, "market": {}, "stage": {}, "measured": {},
           "first_decision_ts": None, "last_decision_ts": None}
    path, _ = default_paths(path)
    for _, r in iter_records(path):
        if "_broken" in r:
            continue
        out["count"] += 1
        out["origin"][r.get("origin") or "-"] = out["origin"].get(r.get("origin") or "-", 0) + 1
        out["market"][r.get("market") or "-"] = out["market"].get(r.get("market") or "-", 0) + 1
        out["stage"][r.get("stage") or "-"] = out["stage"].get(r.get("stage") or "-", 0) + 1
        for k in ("exp_rise_pct", "pred_prob", "eta_min", "target_pct", "cost_bp"):
            if r.get(k) is not None:
                out["measured"][k] = out["measured"].get(k, 0) + 1
        ts = r.get("decision_ts")
        if ts:
            out["first_decision_ts"] = min(out["first_decision_ts"] or ts, ts)
            out["last_decision_ts"] = max(out["last_decision_ts"] or ts, ts)
    return out


def selftest() -> int:
    import tempfile
    ok = []

    def chk(name, cond, detail=""):
        ok.append(bool(cond))
        print(("PASS " if cond else "FAIL ") + name + ((" — %s" % detail) if (detail and not cond) else ""))

    saved_env = {k: os.environ.get(k) for k in
                 ("FORECAST_LEDGER_PATH", "FORECAST_LEDGER_ERROR_PATH")}
    with tempfile.TemporaryDirectory() as td:
        # 회귀 테스트가 **실제 원장**을 오염시키지 않도록 경로를 임시로 돌린다.
        os.environ["FORECAST_LEDGER_PATH"] = os.path.join(td, "default.jsonl")
        os.environ["FORECAST_LEDGER_ERROR_PATH"] = os.path.join(td, "errors.jsonl")
        p, h = os.path.join(td, "l.jsonl"), os.path.join(td, "l.head.json")
        r1 = build_record(rec_id="abc", market="UP", symbol="KRW-X", decision_ts=1000,
                          horizon_sec=3600, exp_rise_pct=1.5, pred_prob=0.42, target_pct=3.0)
        chk("빌드: forecast_id 결정적", r1["forecast_id"] == forecast_id("abc", "precursor", 3600))
        chk("빌드: 값 없으면 미측정", build_record(rec_id="z")["exp_rise_state"] == "unmeasured")
        add = record_many([r1, dict(r1)], p, h)
        chk("멱등: 같은 판단 두 번 넣어도 1행", add["added"] == 1 and add["duplicate"] == 1, str(add))
        r2 = build_record(rec_id="def", market="KR", symbol="005930", decision_ts=2000,
                          horizon_sec=3600, exp_rise_pct=0.7, pred_prob=0.31)
        record_many([r2], p, h)
        v = verify_chain(p, h)
        chk("사슬: 정상 2행 PASS", v["ok"] and v["count"] == 2, str(v))
        # 변조 — 2번째 줄 값 바꿔치기
        lines = open(p, encoding="utf-8").read().splitlines()
        d = json.loads(lines[1]); d["pred_prob"] = 0.99
        open(p, "w", encoding="utf-8").write(lines[0] + "\n" + json.dumps(d, ensure_ascii=False) + "\n")
        v2 = verify_chain(p, h)
        chk("변조 탐지: 값 바꾸면 실패", (not v2["ok"]) and any(e["kind"] == "record_hash_mismatch"
                                                           for e in v2["errors"]), str(v2))
        # 꼬리 삭제
        open(p, "w", encoding="utf-8").write(lines[0] + "\n")
        v3 = verify_chain(p, h)
        chk("꼬리 삭제 탐지: head 불일치", (not v3["ok"]) and bool(v3.get("head_mismatch")), str(v3))
        # 훅 실패 무해성 — 없는 경로에 쓰기 시도해도 예외 없음
        # 디렉터리를 파일 경로로 주면 append 가 실패한다(IsADirectoryError) — 훅 무해성 검증.
        res = hook_precursor({"exp_rise_pct": 1.0}, rec_id="x", path=td,
                             head_path=os.path.join(td, "h.json"))
        chk("훅: 쓰기 실패해도 예외 없음", res is None)
        chk("훅 실패는 오류 파일에만 남는다",
            os.path.exists(os.environ["FORECAST_LEDGER_ERROR_PATH"]))
        # 스풀 병합 — 실시간 훅이 액션 state/ 에 쓴 원장을 정본으로 옮긴다(멱등·origin 보존).
        spool = os.path.join(td, "spool.jsonl")
        s1 = build_record(rec_id="live1", market="UP", symbol="KRW-Y", decision_ts=3000,
                          horizon_sec=3600, exp_rise_pct=2.0, pred_prob=0.5)
        s2 = build_record(rec_id="abc", market="UP", symbol="KRW-X", decision_ts=1000,
                          horizon_sec=3600, exp_rise_pct=1.5, pred_prob=0.42)   # 정본과 중복
        record_many([s1, s2], spool)
        res = import_spool(spool, p, h)
        chk("스풀 병합: 신규 1·중복 1", res["added"] == 1 and res["duplicate"] == 1, str(res))
        chk("스풀 병합 후 사슬 정상", verify_chain(p, h)["ok"])
        origins = {}
        for _, r in iter_records(p):
            origins[r.get("origin")] = origins.get(r.get("origin"), 0) + 1
        chk("스풀 병합: origin=live_hook 보존", origins.get("live_hook") == 2, str(origins))
        chk("스풀 재병합: 멱등(추가 0)", import_spool(spool, p, h)["added"] == 0)
        chk("기본 경로가 환경변수를 따른다",
            default_paths()[0] == os.environ["FORECAST_LEDGER_PATH"])
    for k, v in saved_env.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v
    print("== %d/%d PASS ==" % (sum(ok), len(ok)))
    return 0 if all(ok) else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="예측값 append-only 원장")
    ap.add_argument("--verify", action="store_true")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--backfill", action="store_true")
    ap.add_argument("--import-spool", nargs="?", const=SPOOL_PATH, default=None,
                    help="발송 회차 스풀 원장(기본: 🚀-실시간-추천-발송-연결/state/)을 정본에 병합")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--db", default=REC_DB)
    ap.add_argument("--path", default=None)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    if a.selftest:
        return selftest()
    if a.import_spool:
        res = import_spool(a.import_spool, a.path, dry_run=a.dry_run)
        print(json.dumps(res, ensure_ascii=False, indent=1))
        return 0 if (res.get("spool_verified") in (True, None)) else 1
    if a.backfill:
        rows = backfill_rows(a.db)
        a.path = a.path or default_paths()[0]
        if a.dry_run:
            print(json.dumps({"would_add": len(rows), "sample": rows[:2]}, ensure_ascii=False, indent=1))
            return 0
        res = record_many(rows, a.path)
        print(json.dumps(dict(res, total_rows=len(rows), verify=verify_chain(a.path)), ensure_ascii=False))
        return 0
    if a.verify:
        v = verify_chain(a.path)
        print(json.dumps(v, ensure_ascii=False, indent=1) if a.json else
              ("PASS 원장 사슬 정상 (%d행, seq %s)" % (v["count"], v["last_seq"]) if v["ok"]
               else "FAIL 원장 사슬 이상: %s" % json.dumps(v["errors"][:5], ensure_ascii=False)))
        return 0 if v["ok"] else 1
    if a.stats:
        print(json.dumps(stats(a.path), ensure_ascii=False, indent=1))
        return 0
    print(__doc__)
    return 0


if __name__ == "__main__":
    sys.exit(main())
