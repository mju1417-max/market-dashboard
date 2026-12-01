#!/usr/bin/env python3
"""외부 장애 감시 코어 (제83차 트랙A 3-4 초안).

워크플로 초안(`watchdog_draft.yml`)과 로컬 dry-run 이 **같은 로직**을 쓰도록 분리했다.
네트워크는 읽기만 한다(공개 status.json). 알림은 전이(정상↔장애)에서만 1회.

판정
  · 수집 세션 판정: KR 09:00~15:30 KST(주중) / US 프리 19:00~11:00 KST(주중) / UP 24시간
  · status.json `generated_at` 나이: 세션 중 >15분 STALE, >35분 DOWN / 세션 밖 >180분 DOWN
  · 시장별 collector_last_run_at 나이도 같은 문턱으로 본다(부분 장애)
"""
from __future__ import annotations

import json
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))

STALE_MIN = 15
DOWN_MIN = 35
OFFSESSION_DOWN_MIN = 180


def parse_ts(s):
    if not s:
        return None
    try:
        d = datetime.fromisoformat(str(s))
        return d if d.tzinfo else d.replace(tzinfo=KST)
    except ValueError:
        return None


def session_state(market_key, now):
    """(in_session, label)"""
    wd = now.weekday()  # 0=월
    m = now.hour * 60 + now.minute
    if market_key == "upbit":
        return True, "always"
    if market_key == "kr":
        if wd >= 5:
            return False, "weekend"
        return (9 * 60 <= m < 15 * 60 + 30), "09:00-15:30 KST"
    if market_key == "us":
        # 프리마켓 04:00 ET = 19:00 KST, 에프터장 끝 20:00 ET = 11:00 KST(다음날)
        if wd >= 5 and not (wd == 6 and m < 11 * 60):
            return False, "weekend"
        return (m >= 19 * 60 or m < 11 * 60), "19:00-11:00 KST"
    return True, "unknown"


def verdict(status, now, *, stale_min=STALE_MIN, down_min=DOWN_MIN,
            off_down_min=OFFSESSION_DOWN_MIN):
    gen = parse_ts(status.get("generated_at"))
    age_min = round((now - gen).total_seconds() / 60, 2) if gen else None
    if age_min is None:
        return {"state": "DOWN", "reason": "no_generated_at", "age_min": None, "markets": {}}
    in_sess, label = session_state("_all", now)
    mk = {}
    worst = "OK"
    for key, m in (status.get("markets") or {}).items():
        s_in, s_label = session_state(key, now)
        lr = parse_ts((m or {}).get("collector_last_run_at") or (m or {}).get("last_fetched_at"))
        lage = round((now - lr).total_seconds() / 60, 2) if lr else None
        state = "OK"
        if s_in and lage is not None and lage > down_min:
            state = "DOWN"
        elif s_in and lage is not None and lage > stale_min:
            state = "STALE"
        # 세션 밖은 시장별로 경보하지 않는다(정상 휴장과 장애를 구분). 전체 스냅숏 나이로만 판정.
        mk[key] = {"in_session": s_in, "session": s_label, "collector_age_min": lage, "state": state}
        if state == "DOWN":
            worst = "DOWN"
        elif state == "STALE" and worst == "OK":
            worst = "STALE"
    # 전체 스냅숏 신선도
    if age_min > down_min and any(v["in_session"] for v in mk.values()):
        worst = "DOWN"
        reason = f"status_age {age_min}m > {down_min}m (세션 중)"
    elif age_min > stale_min and any(v["in_session"] for v in mk.values()):
        worst = "STALE" if worst == "OK" else worst
        reason = f"status_age {age_min}m > {stale_min}m (세션 중)"
    elif age_min > off_down_min:
        worst = "DOWN"
        reason = f"status_age {age_min}m > {off_down_min}m (세션 밖)"
    else:
        reason = "fresh"
    return {"state": worst, "reason": reason, "age_min": age_min, "markets": mk}


def transition(prev_state, new_state):
    """알림이 필요한 전이만 돌려준다."""
    if prev_state == new_state:
        return None
    if new_state == "DOWN" and prev_state != "DOWN":
        return "장애"
    if prev_state == "DOWN" and new_state == "OK":
        return "복구"
    if prev_state == "DOWN" and new_state == "STALE":
        return None            # 아직 회복 아님
    if new_state == "STALE" and prev_state == "OK":
        return "지연"          # 경고 1회
    return None


def message(kind, v, now, extra=""):
    lines = [f"[{kind}] 시장 데이터 파이프라인 {kind}",
             f"판정 시각 {now.strftime('%Y-%m-%d %H:%M KST')}",
             f"상태 {v['state']} · 사유 {v['reason']} · 스냅숏 나이 {v['age_min']}분"]
    for k, m in v["markets"].items():
        lines.append(f"· {k}: {m['state']} (세션 {'중' if m['in_session'] else '밖'}, 수집기 {m['collector_age_min']}분 전)")
    if extra:
        lines.append(extra)
    return "\n".join(lines)
