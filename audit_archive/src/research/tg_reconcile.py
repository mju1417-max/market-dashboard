#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""저널 `uncertain` 배치 ↔ 발송 원장 대조 — `accepted` 승격 (격리 후보, 재전송 없음).

`uncertain` = 요청이 나간 뒤 응답을 못 받은 상태다. 텔레그램에는 멱등 키가 없어
**재전송은 중복, 미전송은 유실**이다. 그래서 추정하지 않고 원장으로 확인한다.

2026-12-05 09:19 실측: 배치 1개(7사건)가 `restart: delivery unknown` 으로 남았지만
실제로는 09:20:45 에 `message_id=3556` 으로 정상 접수됐다. 그런데 승격 근거를
**본문 해시 하나**로 잡으면 위험하다 — 같은 본문이 다른 날·다른 채팅으로도 나갈 수 있다.
그래서 아래 **조합**을 모두 만족할 때만 승격한다.

  1. `text_sha256`(원장) == sha256(batch.payload)[:16]   ← 본문
  2. `chat_tail`(원장) == 현재 chat_id 끝 4자리           ← 목적지
  3. `sent_at`(원장)의 KST 날짜 == 배치 사건일(KST)        ← 날짜
  4. 같은 조합의 원장 행이 **정확히 1개**                  ← 유일성
  5. (있으면 우선) 원장 `batch_id` == 배치 id               ← 강한 일치

하나라도 어긋나면 승격하지 않고 `uncertain` 으로 남긴다(사람 확인 항목).

경계: 저널 `mode=ro` 조회는 `--dry-run`, 쓰기는 `--apply` 일 때만. 발송은 절대 하지 않는다.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import tg_marker_guard as MG  # noqa: E402


def _sha16(text: str) -> str:
    return hashlib.sha256(str(text).encode("utf-8")).hexdigest()[:16]


def _kst_day(value) -> str:
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), KST).strftime("%Y%m%d")
    v = str(value or "").strip().replace("Z", "+00:00")
    if not v:
        return ""
    try:
        d = datetime.fromisoformat(v[:32])
    except ValueError:
        return MG.normalize_date(v)
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)      # 저널 `at` 은 UTC(+00:00)
    return d.astimezone(KST).strftime("%Y%m%d")


def uncertain_batches(db_path):
    con = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True, timeout=5)
    try:
        rows = con.execute(
            "SELECT id, payload, evidence FROM batches WHERE state='uncertain'").fetchall()
        out = []
        for bid, payload, evidence in rows:
            ats = [r[0] for r in con.execute(
                "SELECT e.at FROM membership m JOIN events e ON e.key=m.key"
                " WHERE m.batch=?", (bid,)).fetchall()]
            out.append({"batch_id": bid, "payload": payload, "evidence": evidence,
                        "events": len(ats), "event_times": ats})
        return out
    finally:
        con.close()


def candidate_rows(batch, ledger_rows, *, chat_tail):
    """원장에서 이 배치를 가리키는 행만. 근거별로 나눠 돌려준다."""
    sha = _sha16(batch["payload"])
    days = sorted({d for d in (_kst_day(t) for t in batch["event_times"]) if d})
    strong, combo = [], []
    for r in ledger_rows:
        if r.get("ok") is not True or not r.get("message_id"):
            continue
        if r.get("batch_id") and r.get("batch_id") == batch["batch_id"]:
            strong.append(r)
            continue
        if str(r.get("text_sha256") or "")[:16] != sha:
            continue
        if str(r.get("chat_tail") or "") != str(chat_tail or ""):
            continue
        if days and _kst_day(r.get("sent_at")) not in days:
            continue
        combo.append(r)
    return sha, days, strong, combo


def reconcile(db_path, ledger_path, *, chat_tail=None, apply=False):
    ledger_rows = MG.ledger_rows(ledger_path)
    out = {"db": str(db_path), "ledger": str(ledger_path), "chat_tail": chat_tail,
           "applied": bool(apply), "batches": [], "promoted": 0, "held": 0}
    journal = None
    if apply:
        jdir = Path(db_path).resolve().parent
        sys.path.insert(0, str(jdir.parent.parent.parent / "research"))
        import durable_events as DE              # 운영과 같은 저널 구현
        journal = DE.Journal(str(db_path))
    try:
        for b in uncertain_batches(db_path):
            sha, days, strong, combo = candidate_rows(b, ledger_rows, chat_tail=chat_tail)
            row = None
            basis = ""
            if len(strong) == 1:
                row, basis = strong[0], "batch_id"
            elif len(combo) == 1:
                row, basis = combo[0], "sha+chat_tail+date"
            rec = {"batch_id": b["batch_id"], "events": b["events"], "payload_sha16": sha,
                   "days": days, "strong": len(strong), "combination": len(combo)}
            if row is not None:
                rec.update(decision="promote", basis=basis, message_id=row.get("message_id"),
                           sent_at=row.get("sent_at"), text_sha256=row.get("text_sha256"))
                if apply and journal is not None:
                    journal.resolve(b["batch_id"], "accepted",
                                    "reconciled from delivery ledger: %s message_id=%s sent_at=%s"
                                    % (basis, row.get("message_id"), row.get("sent_at")))
                    rec["written"] = True
                out["promoted"] += 1
            else:
                why = ("ambiguous(combination=%d)" % len(combo) if len(combo) > 1 else
                       "no matching ledger row")
                rec.update(decision="hold", reason=why)
                out["held"] += 1
            out["batches"].append(rec)
    finally:
        if journal is not None:
            journal.close()
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--ledger", required=True)
    ap.add_argument("--chat-tail", default=None)
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args(argv)
    out = reconcile(a.db, a.ledger, chat_tail=a.chat_tail, apply=a.apply)
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
