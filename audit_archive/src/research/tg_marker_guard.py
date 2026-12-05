#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""04시 보고 마커 정규화 · 원자 기록 · 멱등 가드 (격리 후보).

2026-12-05 04:14 실사고
  · 생성기 `--send` 가 120초에 끊긴 뒤 AI 가 직접 보냈고(`message_id=3537`), 남은 마커는
    `{date:"2026-12-05", cutoff_kst:…}` 였다. 생성기 형식은 `{date:"20261205", cutoff:…}`.
  · 그래서 `prev["date"]==today` 가드가 걸리지 않아, 같은 회차 `--send` 를 다시 돌리면
    **같은 04시 보고가 한 번 더** 나갈 수 있었다(오늘은 재실행 0이라 실제 중복 0).
  · `auto_report_delivery.jsonl` 은 직접 발송 경로에서 아예 쓰이지 않아 API 원장이 없었다.

이 모듈이 하는 것
  1. `normalize_date`  — "2026-12-05" · "20261205" · datetime → "20261205"
     `normalize_cutoff` — "2026-12-05 04:00" · "04:00" · datetime → "YYYY-MM-DD HH:MM"
  2. `atomic_write_json` — 같은 디렉터리 temp + fsync + `os.replace` (부분 파일 0)
  3. `atomic_append_jsonl` — `O_APPEND` 파일에 **한 번의 write** 로 줄 전체 기록(찢김 0)
  4. `is_duplicate` — 마커(정규화) + 원장(날짜 + 본문해시) **둘 다** 본다.
     어느 한쪽만으로 막지 않는다(마커만 → 직접 발송 누락, 원장만 → 같은 본문 재전송 오판).
  5. `idempotency_key` — date + cutoff + body_sha16.

경계: 순수 함수. 발송·정책 결정 없음.
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))


def normalize_date(value) -> str:
    """"2026-12-05" / "20261205" / datetime / epoch → "YYYYMMDD"."""
    if isinstance(value, datetime):
        return value.astimezone(KST).strftime("%Y%m%d") if value.tzinfo else value.strftime("%Y%m%d")
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), KST).strftime("%Y%m%d")
    s = str(value or "").strip()
    if not s:
        return ""
    digits = "".join(ch for ch in s if ch.isdigit())
    if len(digits) >= 8:
        return digits[:8]
    return ""


def normalize_cutoff(value) -> str:
    """"2026-12-05 04:00" / datetime / epoch → "YYYY-MM-DD HH:MM" (KST)."""
    if isinstance(value, datetime):
        d = value if value.tzinfo else value.replace(tzinfo=KST)
        return d.astimezone(KST).strftime("%Y-%m-%d %H:%M")
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), KST).strftime("%Y-%m-%d %H:%M")
    s = str(value or "").strip().replace("T", " ")
    if not s:
        return ""
    try:
        d = datetime.fromisoformat(s[:16])
        if d.tzinfo is None:
            d = d.replace(tzinfo=KST)
        return d.astimezone(KST).strftime("%Y-%m-%d %H:%M")
    except ValueError:
        return ""


def atomic_write_json(path, payload, *, indent=1) -> Path:
    """같은 디렉터리에 temp 를 쓰고 fsync 후 `os.replace` — 반쯤 쓴 파일이 남지 않는다."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(p.parent), prefix="." + p.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, ensure_ascii=False, indent=indent))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, p)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return p


def atomic_append_jsonl(path, record) -> Path:
    """JSONL 한 줄을 **한 번의 write** 로 append (줄 찢김 방지)."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    line = (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(str(p), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)
    return p


def body_sha16(text: str) -> str:
    return hashlib.sha256(str(text).encode("utf-8")).hexdigest()[:16]


def idempotency_key(date, cutoff, body_sha16_) -> str:
    return "%s|%s|%s" % (normalize_date(date), normalize_cutoff(cutoff), str(body_sha16_ or ""))


def ledger_rows(ledger_path):
    p = Path(ledger_path)
    if not p.exists():
        return []
    out = []
    for line in p.read_text(encoding="utf-8").splitlines():
        try:
            out.append(json.loads(line))
        except Exception:
            continue
    return out


def ledger_sent(ledger_path, *, date, text_sha16=None, api="sendMessage"):
    """원장에서 '그 날 같은 본문'이 서버 접수(ok+message_id)됐는지. 날짜는 양쪽 표기를 맞춘다."""
    day = normalize_date(date)
    for r in ledger_rows(ledger_path):
        if r.get("ok") is not True or not r.get("message_id"):
            continue
        if api and r.get("api") and r.get("api") != api:
            continue
        if day and normalize_date(r.get("sent_at")) != day:
            continue
        if text_sha16 and str(r.get("text_sha256") or "")[:16] != str(text_sha16)[:16]:
            continue
        return r
    return None


def is_duplicate(marker, ledger_path, *, today, cutoff, text_sha16):
    """(중복?, 이유, 근거행). 마커·원장을 **함께** 본다.

    · 마커: 날짜(정규화) + 회차(cutoff 정규화) 가 같으면 중복.
      직접 발송 마커처럼 `cutoff` 가 없고 `cutoff_kst` 만 있어도 정규화해 비교한다.
    · 원장: 같은 날 + 같은 본문 해시가 서버 접수됐으면 중복(마커가 사라져도 막힌다).
    · `sent_at`+`body_sha` 가 같으면 회차 표기가 달라도 중복으로 본다(멱등 키).
    """
    marker = marker or {}
    day, cut = normalize_date(today), normalize_cutoff(cutoff)
    m_day = normalize_date(marker.get("date"))
    m_cut = normalize_cutoff(marker.get("cutoff") or marker.get("cutoff_kst"))
    if m_day and m_day == day and (not cut or not m_cut or m_cut == cut):
        return True, "marker:date+cutoff", marker
    row = ledger_sent(ledger_path, date=day, text_sha16=text_sha16)
    if row is not None:
        return True, "ledger:date+sha", row
    return False, "", None


def marker_payload(*, today, cutoff, sent_at, text_sha16, message_id, mock=False,
                   mode="daily_report", extra=None):
    """생성기 형식과 같은 마커. `cutoff_kst`·`mode` 는 부가 정보로만 남긴다."""
    out = {"date": normalize_date(today), "cutoff": normalize_cutoff(cutoff),
           "sent_at": sent_at, "text_sha16": text_sha16,
           "message_id": message_id, "mock": bool(mock), "mode": mode}
    if extra:
        out.update(extra)
    return out
