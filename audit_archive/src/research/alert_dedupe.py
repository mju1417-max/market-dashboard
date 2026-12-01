#!/usr/bin/env python3
"""중요 텔레그램 알림 사건별 중복 제거 — 제88차 통합 #18821 4항.

정책(요약, 전문 `research/ALERT_POLICY.md`)
  * **사건(event) 단위**로 한 번만 보낸다. 사건 키 = (종류, 대상, 고유 식별자).
  * 같은 사건의 **상태가 바뀌면** 다시 보낸다(예: 장애 → 복구).
  * **반복 상태 보고**(같은 사건·같은 상태의 재확인)는 보내지 않고 04시 보고에 합친다.
  * 실전 추천은 이 모듈의 대상이 아니다 — 승인·자격을 충족한 신호는 **회차 즉시** 나간다(발송 잠금 그대로).
  * 실거래·자동주문·동결 전략·`live_enabled=false` 는 이 모듈이 건드리지 않는다.

저장: append-only JSONL(기본 `research/.daily/alert_dedupe.jsonl`). 각 줄
  {at, kind, key, state, fingerprint, action: sent|suppressed_duplicate|deferred_to_04}
실패해도 예외를 올리지 않는다(발송 경로를 죽이지 않는다).

CLI
  python3 research/alert_dedupe.py --selftest
  python3 research/alert_dedupe.py --stats --hours 24
"""
import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
R = Path(__file__).resolve().parent
WS = R.parent
DEFAULT_LEDGER = R / ".daily" / "alert_dedupe.jsonl"

# 이 종류들은 '반복 상태'이므로 같은 상태면 보내지 않고 04시로 넘긴다.
STATUS_KINDS = {"status", "heartbeat", "stale", "retry", "degraded", "budget"}
# 이 종류들은 사건 자체가 새로우면 1회 즉시 발송한다.
EVENT_KINDS = {"incident", "recovery", "posid_news", "trade_event", "close", "open"}


def now_kst():
    return datetime.now(KST)


def fingerprint(text):
    return hashlib.sha1(str(text or "").encode("utf-8")).hexdigest()[:16]


def _read(ledger):
    rows = []
    try:
        with open(ledger, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except Exception:
                    continue
    except OSError:
        pass
    return rows


def decide(kind, key, state=None, *, ledger=None, window_hours=24, now=None, extra=None, write=True):
    """이 알림을 보낼지 결정하고 원장에 남긴다. 반환: (send: bool, action: str, reason: str).

    · 같은 key 가 window 안에 있고 state 가 같으면 → 보내지 않는다(반복).
      - kind 가 STATUS_KINDS 면 `deferred_to_04`(04시 보고로 합침)
      - 그 밖이면 `suppressed_duplicate`
    · state 가 다르면 → 보낸다(상태 변화).
    · 처음 보 는 key → 보낸다.
    """
    ledger = Path(ledger or os.environ.get("ALERT_DEDUPE_LEDGER") or DEFAULT_LEDGER)
    now = now or now_kst()
    kind = str(kind or "event")
    key = str(key)
    state = "" if state is None else str(state)
    rows = [r for r in _read(ledger) if r.get("key") == key]
    cutoff = (now - timedelta(hours=window_hours)).isoformat(timespec="seconds")
    recent = [r for r in rows if str(r.get("at", "")) >= cutoff]
    same = [r for r in recent if str(r.get("state", "")) == state]
    if same:
        action = "deferred_to_04" if kind in STATUS_KINDS else "suppressed_duplicate"
        send, reason = False, "같은 사건·같은 상태가 %s 에 이미 처리됨(%s)" % (same[-1].get("at"), action)
    elif recent:
        send, action, reason = True, "sent", "같은 사건의 **상태 변화** — 다시 보낸다"
    else:
        send, action, reason = True, "sent", "새 사건"
    rec = {"at": now.isoformat(timespec="seconds"), "kind": kind, "key": key, "state": state,
           "action": action, "reason": reason, "ledger": str(ledger)}
    if extra:
        rec["extra"] = extra
    if not write:                 # dry: 판단만 하고 기록하지 않는다(발송 성공 뒤에 기록)
        return send, action, reason
    try:
        ledger.parent.mkdir(parents=True, exist_ok=True)
        with open(ledger, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except OSError:
        pass                     # 기록 실패가 발송을 막지 않는다(중복 위험은 남지만 침묵보다 낫다)
    return send, action, reason


def stats(hours=24, ledger=None, now=None):
    """최근 N시간 처리 집계 — 04시 보고·체크리스트가 읽는다."""
    ledger = Path(ledger or DEFAULT_LEDGER)
    now = now or now_kst()
    cutoff = (now - timedelta(hours=hours)).isoformat(timespec="seconds")
    rows = [r for r in _read(ledger) if str(r.get("at", "")) >= cutoff]
    by_action = {}
    by_kind = {}
    for r in rows:
        by_action[r.get("action")] = by_action.get(r.get("action"), 0) + 1
        by_kind[r.get("kind")] = by_kind.get(r.get("kind"), 0) + 1
    return {"ledger": str(ledger.relative_to(WS)) if str(ledger).startswith(str(WS)) else str(ledger),
            "hours": hours, "n": len(rows), "by_action": by_action, "by_kind": by_kind,
            "suppressed": by_action.get("suppressed_duplicate", 0),
            "deferred_to_04": by_action.get("deferred_to_04", 0),
            "sent": by_action.get("sent", 0)}


def selftest():
    import tempfile
    ok, fail = 0, []

    def chk(name, cond, detail=None):
        nonlocal ok
        if cond:
            ok += 1
            print("PASS %s" % name)
        else:
            fail.append(name)
            print("FAIL %s %s" % (name, detail))

    with tempfile.TemporaryDirectory() as td:
        led = Path(td) / "dedupe.jsonl"
        now = now_kst()
        s1, a1, _ = decide("incident", "upbit:db_lock", "down", ledger=led, now=now)
        chk("D1 새 사건 → 발송", s1 and a1 == "sent", (s1, a1))
        s2, a2, _ = decide("incident", "upbit:db_lock", "down", ledger=led,
                           now=now + timedelta(minutes=5))
        chk("D2 같은 사건·같은 상태 → 중복 억제", (not s2) and a2 == "suppressed_duplicate", (s2, a2))
        s3, a3, _ = decide("incident", "upbit:db_lock", "recovered", ledger=led,
                           now=now + timedelta(minutes=30))
        chk("D3 상태 변화 → 발송", s3 and a3 == "sent", (s3, a3))
        s4, a4, _ = decide("status", "heartbeat:kr", "stale", ledger=led, now=now)
        s5, a5, _ = decide("status", "heartbeat:kr", "stale", ledger=led, now=now + timedelta(minutes=5))
        chk("D4 반복 상태 → 04시로 합침", s4 and (not s5) and a5 == "deferred_to_04", (s4, a4, s5, a5))
        s6, _, _ = decide("incident", "upbit:db_lock", "down", ledger=led,
                          now=now + timedelta(hours=30))
        chk("D5 창(24h) 지난 같은 상태 → 다시 발송", s6, s6)
        st = stats(24, ledger=led, now=now + timedelta(hours=2))
        chk("D6 집계(억제·04시 합침)", st["suppressed"] == 1 and st["deferred_to_04"] == 1, st)
        s7, a7, _ = decide("live_recommendation", "UP:BTC", "tier", ledger=led, now=now)
        chk("D7 실전 추천은 이 모듈이 막지 않는다(별도 경로)", s7, (s7, a7))
    print("\n%d/%d PASS" % (ok, ok + len(fail)))
    return 0 if not fail else 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--hours", type=float, default=24)
    a = ap.parse_args()
    if a.selftest:
        return selftest()
    if a.stats:
        print(json.dumps(stats(a.hours), ensure_ascii=False, indent=1))
        return 0
    ap.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
