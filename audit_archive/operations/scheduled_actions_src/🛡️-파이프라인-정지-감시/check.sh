#!/bin/sh
set -e
python3 - <<'PY'
"""5분마다 대시보드 status.json의 신선도를 본다. 신선하면 조용히, 멈췄으면 ntfy로 경보.

경보는 이 스크립트가 직접 보낸다(AI 회차를 열지 않는다). 어떤 결과에서도 exit 1.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

STATE = Path("state")
LAST_PATH = STATE / "last_check.json"
NOTIFIED_PATH = STATE / "notified.json"

URL = "https://mju1417-max.github.io/market-dashboard/data/status.json"
TOPIC = "pickle-watch-mju1417-7567de97"
MAX_AGE_MIN = float(os.environ.get("WATCH_MAX_AGE_MIN") or 30)
REALERT_MIN = float(os.environ.get("WATCH_REALERT_MIN") or 60)


def load(path, default):
    try:
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        pass
    return default


def save(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, path)


def notify(title, message):
    body = json.dumps({
        "topic": TOPIC,
        "title": title,
        "message": message,
        "priority": 4,
        "tags": ["rotating_light"],
    }, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        "https://ntfy.sh/", data=body, method="POST",
        headers={"Content-Type": "application/json; charset=utf-8"},
    )
    with urllib.request.urlopen(req, timeout=12) as resp:
        return resp.status


now = datetime.now(timezone.utc)
raw = None
http_status = None
err = None
for attempt in (1, 2):
    try:
        with urllib.request.urlopen(URL + "?watchdog=%d" % int(time.time()), timeout=12) as resp:
            http_status = resp.status
            raw = resp.read().decode("utf-8", "replace")
        break
    except urllib.error.HTTPError as exc:
        http_status = exc.code
        err = "HTTP %s" % exc.code
    except Exception as exc:
        err = "%s: %s" % (type(exc).__name__, exc)
    if attempt == 1:
        time.sleep(3)

observation = {"checked_at": now.isoformat(), "url": URL, "http_status": http_status}
problem = None
age_min = None
generated_at = None

if raw is None:
    problem = "access"
    observation["result"] = "access_failed"
    observation["error"] = err
else:
    try:
        data = json.loads(raw)
        generated_at = data["generated_at"]
        ts = datetime.fromisoformat(str(generated_at).replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        age_min = (now - ts).total_seconds() / 60.0
        observation["result"] = "stale" if age_min > MAX_AGE_MIN else "fresh"
        observation["generated_at"] = generated_at
        observation["age_min"] = round(age_min, 1)
        if age_min > MAX_AGE_MIN:
            problem = "stale"
    except Exception as exc:
        problem = "format"
        observation["result"] = "format_error"
        observation["error"] = "%s: %s" % (type(exc).__name__, exc)

if problem is None:
    observation["alerted"] = False
    save(LAST_PATH, observation)
    # 정상으로 돌아왔으니 재경보 억제 창을 해제한다: 다음 장애는 즉시 경보.
    try:
        if NOTIFIED_PATH.exists():
            NOTIFIED_PATH.unlink()
    except Exception:
        pass
    print("fresh: generated_at=%s age=%.1fmin" % (generated_at, age_min))
    sys.exit(1)

# 같은 장애에서 REALERT_MIN 분에 1회만 경보한다.
notified = load(NOTIFIED_PATH, {})
last_alert = None
try:
    if notified.get("last_alert_at"):
        last_alert = datetime.fromisoformat(notified["last_alert_at"])
        if last_alert.tzinfo is None:
            last_alert = last_alert.replace(tzinfo=timezone.utc)
except Exception:
    last_alert = None
too_soon = last_alert is not None and (now - last_alert).total_seconds() < REALERT_MIN * 60

alerted = False
alert_error = None
if too_soon:
    print("%s: 이미 %s에 경보함 (재경보 억제 중)" % (problem, last_alert.isoformat()))
elif problem == "stale":
    try:
        notify("파이프라인 정지",
               "status.json 이 %.0f분째 갱신되지 않았습니다.\n"
               "generated_at: %s\n"
               "확인 순서: ① 5분 액션 실행 여부 ② research/.dashboard_pat 만료 ③ GitHub Pages\n"
               "(같은 장애는 60분에 1회 알림)" % (age_min, generated_at))
        alerted = True
    except Exception as exc:
        alert_error = "%s: %s" % (type(exc).__name__, exc)
elif problem == "access":
    try:
        notify("대시보드 접속 실패",
               "status.json 을 2회 연속 받지 못했습니다 (%s).\n"
               "확인: GitHub Pages 상태 / 저장소 공개 여부\n"
               "(같은 장애는 60분에 1회 알림)" % err)
        alerted = True
    except Exception as exc:
        alert_error = "%s: %s" % (type(exc).__name__, exc)
else:
    try:
        notify("대시보드 형식 오류",
               "status.json 은 받았지만 generated_at 을 읽지 못했습니다 (%s).\n"
               "확인: export_dashboard_json.py / push_dashboard_api.py" % observation.get("error"))
        alerted = True
    except Exception as exc:
        alert_error = "%s: %s" % (type(exc).__name__, exc)

if alerted:
    save(NOTIFIED_PATH, {"last_alert_at": now.isoformat(), "problem": problem,
                         "detail": {k: v for k, v in observation.items() if k in
                                    ("generated_at", "age_min", "http_status", "error")}})
observation["alerted"] = alerted
if alert_error:
    observation["alert_error"] = alert_error
save(LAST_PATH, observation)
print("%s: 경보=%s%s" % (problem, alerted, (" (" + alert_error + ")") if alert_error else ""))
sys.exit(1)
PY
