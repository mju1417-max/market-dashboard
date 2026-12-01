#!/bin/sh
set -e
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
CHECK_T0=$(date +%s 2>/dev/null)
set +e
python3 - <<'PY'
import hashlib
import html as html_lib
import json
import os
import re
import sys
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path

KST = timezone(timedelta(hours=9))
STATE_DIR = Path("state")
SEEN_PATH = STATE_DIR / "seen.json"
PENDING_PATH = STATE_DIR / "pending_alert.json"

QUERIES = [
    "우체국금융개발원 이전",
    "우체국금융개발원 공공기관 이전",
    "우체국금융개발원",
]
KEYWORDS = ("이전", "공공기관", "지방", "사옥", "청사", "2차", "혁신도시")


def load_json(path, default):
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return default


def save_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def fetch_bytes(url):
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "Mozilla/5.0 (compatible; PosidWatch/1.0)"},
    )
    with urllib.request.urlopen(req, timeout=12) as resp:
        return resp.read(2_097_152)


try:
    if PENDING_PATH.exists():
        pending = load_json(PENDING_PATH, None)
        if isinstance(pending, dict) and pending.get("new_items"):
            print(json.dumps(pending, ensure_ascii=False))
            sys.exit(0)

    now = datetime.now(KST)
    seen_data = load_json(SEEN_PATH, {"initialized": False, "seen_ids": []})
    seen_set = set(seen_data.get("seen_ids", []))
    is_init = not seen_data.get("initialized", False)

    new_items = []

    for q in QUERIES:
        url = f"https://news.google.com/rss/search?q={urllib.parse.quote(q)}&hl=ko&gl=KR&ceid=KR:ko"
        try:
            root = ET.fromstring(fetch_bytes(url))
            for it in root.findall(".//item"):
                title = (it.findtext("title") or "").strip()
                link = (it.findtext("link") or "").strip()
                pub = (it.findtext("pubDate") or "").strip()
                if not title:
                    continue
                if "우체국금융개발원" not in title and "우체국금융개발원" not in q:
                    continue
                if not any(kw in title for kw in KEYWORDS):
                    continue
                is_recent = True
                if pub:
                    try:
                        pub_dt = parsedate_to_datetime(pub)
                        if pub_dt.tzinfo is None:
                            pub_dt = pub_dt.replace(tzinfo=timezone.utc)
                        if (now - pub_dt).days > 14:
                            is_recent = False
                    except Exception:
                        pass
                item_id = hashlib.sha1(f"{title}|{link}".encode("utf-8")).hexdigest()[:16]
                if item_id not in seen_set:
                    seen_set.add(item_id)
                    if is_recent:
                        new_items.append({
                            "source": "GoogleNews",
                            "title": title,
                            "pubDate": pub,
                            "link": link,
                        })
        except Exception:
            pass

    # Check POSID official homepage for any notice/banner mentioning relocation
    try:
        html = fetch_bytes("https://www.posid.or.kr").decode("utf-8", errors="ignore")
        for m in re.findall(r">([^<>]{6,120}(?:이전|청사|사옥|공공기관)[^<>]{0,60})<", html):
            clean = re.sub(r"\s+", " ", m).strip()
            if len(clean) < 8:
                continue
            item_id = hashlib.sha1(f"posid|{clean}".encode("utf-8")).hexdigest()[:16]
            if item_id not in seen_set:
                seen_set.add(item_id)
                new_items.append({
                    "source": "POSID 공식홈",
                    "title": clean,
                    "pubDate": now.strftime("%Y-%m-%d %H:%M KST"),
                    "link": "https://www.posid.or.kr",
                })
    except Exception:
        pass

    # Check Naver News search (latest sort=1)
    for q in QUERIES:
        nurl = f"https://search.naver.com/search.naver?where=news&query={urllib.parse.quote(q)}&sort=1"
        try:
            nhtml = fetch_bytes(nurl).decode("utf-8", errors="ignore")
            for href, body in re.findall(r'<a[^>]+href="(https?://[^"]+)"[^>]*>(.*?)</a>', nhtml, re.S):
                if "search.naver.com" in href:
                    continue
                title = html_lib.unescape(re.sub(r"<[^>]+>", "", body))
                title = re.sub(r"새 창 열림$", "", re.sub(r"\s+", " ", title)).strip()
                if len(title) < 12 or len(title) > 160:
                    continue
                if "우체국금융개발원" not in title:
                    continue
                if not any(kw in title for kw in KEYWORDS):
                    continue
                item_id = hashlib.sha1(f"naver|{href}".encode("utf-8")).hexdigest()[:16]
                if item_id not in seen_set:
                    seen_set.add(item_id)
                    new_items.append({
                        "source": "NaverNews",
                        "title": title,
                        "pubDate": now.strftime("%Y-%m-%d %H:%M KST"),
                        "link": href,
                    })
        except Exception:
            pass

    save_json(SEEN_PATH, {
        "initialized": True,
        "last_checked_at": now.isoformat(),
        "seen_ids": sorted(seen_set)[-2000:],
    })

    if is_init or not new_items:
        sys.exit(1)

    alert = {
        "timestamp": now.strftime("%Y-%m-%d %H:%M KST"),
        "new_items": new_items,
    }
    save_json(PENDING_PATH, alert)
    print(json.dumps(alert, ensure_ascii=False))
    sys.exit(0)

except Exception as error:
    print(f"POSID watch failed: {error}", file=sys.stderr)
    sys.exit(2)
PY
CHECK_RC=$?
CHECK_TG_STATE=""

# ── 텔레그램 직송 (2026-11-23): 새 소식이 잡히면 텔레그램으로만 보내고
# 성공 시 AI를 깨우지 않는다(사용량 0원). 발송 실패 시에만 폴백으로 exit 0.
if [ -f "$CHECK_DIR/state/pending_alert.json" ]; then
    python3 "$CHECK_DIR/../../research/telegram_reporter.py" --market posid \
        --state-dir "$CHECK_DIR/state" >/dev/null 2>&1
    if [ $? -eq 0 ]; then
        CHECK_TG_STATE=tg-sent
        rm -f "$CHECK_DIR/state/pending_alert.json" 2>/dev/null || true
        CHECK_RC=1
    fi
fi
# 무과금 하트비트: 조용한 회차까지 시각·상태(fired|quiet|rc=N)·소요초·예약지연을 1줄 append.
# AI 호출 0. 이 블록은 어떤 경우에도 종료코드를 바꾸지 않는다(마지막 `|| true`).
# sched_delay = 실제시작 - 예약시각 (스케줄러는 시작 시 next_run_at 을 그 회차 시각으로 맞춘다).
#   수동 `scheduled-action check` 회차는 meta 를 갱신하지 않으므로 -1(측정 제외).
CHECK_HB_STATE=quiet
if [ "$CHECK_RC" -eq 0 ]; then CHECK_HB_STATE=fired; fi
if [ "$CHECK_RC" -gt 1 ]; then CHECK_HB_STATE="rc=$CHECK_RC"; fi
if [ "$CHECK_TG_STATE" = "tg-sent" ]; then CHECK_HB_STATE="fired+tg"; fi
CHECK_HB_NOW=$(TZ=Asia/Seoul date '+%s %Y-%m-%d %H:%M:%S KST %M' 2>/dev/null) || CHECK_HB_NOW="0 unknown KST 00"
CHECK_HB_REST=${CHECK_HB_NOW#* }
CHECK_HB_TS=${CHECK_HB_REST% *}
CHECK_HB_EPOCH=${CHECK_HB_NOW%% *}
CHECK_HB_ELAPSED=$(( CHECK_HB_EPOCH - ${CHECK_T0:-$CHECK_HB_EPOCH} ))
if [ "$CHECK_HB_ELAPSED" -lt 0 ]; then CHECK_HB_ELAPSED=0; fi
CHECK_HB_LOG="$CHECK_DIR/state/check_heartbeat.log"
if [ "${CHECK_HB_REST##* }" = "00" ]; then
    tail -n 2000 "$CHECK_HB_LOG" > "$CHECK_HB_LOG.tmp" 2>/dev/null && mv "$CHECK_HB_LOG.tmp" "$CHECK_HB_LOG" 2>/dev/null || rm -f "$CHECK_HB_LOG.tmp" 2>/dev/null
fi
CHECK_HB_DELAY=$(python3 - "$CHECK_DIR" <<'PY' 2>/dev/null || echo -1
import datetime, json, sys, time
EVERY_S = 900
try:
    m = json.load(open(sys.argv[1] + "/meta.json", encoding="utf-8"))
except Exception:
    print(-1); raise SystemExit
def ep(s):
    try:
        return int(datetime.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp())
    except Exception:
        return 0
nr, st = ep(m.get("next_run_at")), ep(m.get("last_started_run_at"))
now = time.time()
print(int(now - nr) if (nr and st and abs(now - st) <= 150) else -1)
PY
)
printf '%s\t%s\t%ss\tsched_delay=%ss\n' "$CHECK_HB_TS" "$CHECK_HB_STATE" "$CHECK_HB_ELAPSED" "$CHECK_HB_DELAY" >> "$CHECK_HB_LOG" 2>/dev/null || true
exit "$CHECK_RC"
