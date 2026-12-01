#!/usr/bin/env python3
"""외부 감시 dry-run (배포 없이 코어 로직만 검증).

1) 실제 공개 status.json 으로 지금 판정
2) 정상 → 장애 → 복구 합성 타임라인: 전이 횟수·감지 지연·오탐 여부
3) 문턱 민감도(스냅숏이 10분 주기로 갱신될 때 감지 지연 상한)
"""
import json, sys, urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from watchdog_core import verdict, transition, message, session_state, STALE_MIN, DOWN_MIN

KST = timezone(timedelta(hours=9))
OUT = Path("<WORKSPACE>/research/.p83_track_a/gh")


def synth_status(now, collector_age_min, market_ages=None):
    """지금 시각 기준 status.json 모양을 합성한다."""
    gen = now - timedelta(minutes=collector_age_min)
    markets = {}
    for k in ("upbit", "kr", "us"):
        age = (market_ages or {}).get(k, collector_age_min)
        markets[k] = {"collector_last_run_at": (now - timedelta(minutes=age)).isoformat(timespec="seconds")}
    return {"generated_at": gen.isoformat(timespec="seconds"), "markets": markets}


def run_timeline(start, minutes, freeze_from, freeze_to, step=1):
    """freeze_from~freeze_to 분 구간에 status.json 갱신이 멈춘 타임라인."""
    prev = None
    events = []
    states = []
    for i in range(minutes + 1):
        now = start + timedelta(minutes=i)
        if freeze_from <= i <= freeze_to:
            age = i - freeze_from
        else:
            age = 0
        v = verdict(synth_status(now, age), now)
        states.append((i, v["state"], v["reason"]))
        kind = transition(prev, v["state"]) if prev is not None else None
        if kind:
            events.append({"minute": i, "at": now.isoformat(timespec="seconds"),
                           "from": prev, "to": v["state"], "kind": kind,
                           "detail_reason": v["reason"],
                           "detect_latency_min": i - freeze_from if kind in ("장애", "지연") else None})
        prev = v["state"]
    return events, states


def main():
    now = datetime.now(KST)
    res = {"kind": "watchdog_dryrun", "at": now.isoformat(timespec="seconds"),
           "thresholds": {"stale_min": STALE_MIN, "down_min": DOWN_MIN}}

    # 1) 실제 공개 스냅숏
    url = "https://mju1417-max.github.io/market-dashboard/data/status.json"
    try:
        req = urllib.request.Request(url + "?t=%d" % int(now.timestamp()),
                                     headers={"User-Agent": "p83-dryrun/1.0"})
        status = json.loads(urllib.request.urlopen(req, timeout=15).read(3_000_000).decode())
        live = verdict(status, now)
        res["live"] = {"fetched": True, "generated_at": status.get("generated_at"),
                       "verdict": live, "message_preview": message(live["state"], live, now)}
    except Exception as exc:
        res["live"] = {"fetched": False, "error": f"{type(exc).__name__}: {exc}"}

    # 2) 합성 타임라인: 09:00 KST 월요일 시작, 40~100분 갱신 정지
    start = datetime(2026, 11, 23, 9, 0, tzinfo=KST)
    events, states = run_timeline(start, 130, freeze_from=40, freeze_to=100)
    res["timeline"] = {
        "scenario": "09:00 시작 · 40분에 갱신 정지 · 100분에 재개(총 130분)",
        "transitions": events,
        "first_down_minute": next((s[0] for s in states if s[1] == "DOWN"), None),
        "false_alarm_before_freeze": any(e["from"] == "OK" and e["to"] != "OK" and e["minute"] < 40 for e in events),
        "recovered": any(e["kind"] == "복구" for e in events),
        "states_sample": [s for s in states if s[0] in (0, 30, 39, 50, 56, 60, 99, 101, 110)],
    }
    # 3) 감지 지연 분석: 워크플로 주기 10분 가정 시 최대 지연
    res["detection"] = {
        "poll_period_min": 10,
        "snapshot_freeze_to_stale_min": STALE_MIN,
        "snapshot_freeze_to_down_min": DOWN_MIN,
        "worst_case_detect_down_min": DOWN_MIN + 10,
        "observed_detect_down_min": res["timeline"]["first_down_minute"] - 40 if res["timeline"]["first_down_minute"] else None,
        "note": "STALE(1차 경고)는 정지 후 15분, DOWN(장애)은 35분 안에 잡힌다. 10분 주기 러너 지연을 더해도 하한 45분.",
    }
    p = OUT / f"watchdog_dryrun_{now.strftime('%Y%m%dT%H%M%S')}.json"
    json.dump(res, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1)[:4000])
    print("WROTE", p)


if __name__ == "__main__":
    main()
