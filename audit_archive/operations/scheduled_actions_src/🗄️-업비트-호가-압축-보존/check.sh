#!/bin/sh
# 업비트 호가 압축 보존 — 7일 삭제 전에 압축할 날짜가 있는가?
#   exit 0 : 압축 대상 있음(stdout = 사실 JSON) → 실행을 연다
#   exit 1 : 대상 없음(정상) → 조용히 끝
#   exit 2 : 관측 실패(stderr = 사유)
# 쓰기는 state/ 에만 한다(read-only 워크스페이스 규약).
cd "$(dirname "$0")" || exit 2
mkdir -p state 2>/dev/null || true
python3 - <<'PY'
import datetime as dt, json, os, sqlite3, sys, time

WS = "/workspace"
SRC = os.path.join(WS, "scheduled-actions", "⚡-업비트-호가-고빈도-수집", "state", "upbit_ob_hf.db")
OUT = os.path.join(WS, "research", "state", "upbit_ob_compact.db")
STATE = os.path.join(os.path.dirname(os.path.abspath("check.sh")), "state")
KST = dt.timezone(dt.timedelta(hours=9))

def fail(msg):
    sys.stderr.write(msg + "\n")
    sys.exit(2)

if not os.path.exists(SRC):
    fail("source db missing: %s" % SRC)
try:
    s = sqlite3.connect("file:%s?mode=ro" % SRC, uri=True, timeout=8)
    raw = [(r[0], r[1]) for r in s.execute(
        "select date(ts,'unixepoch','+9 hours') d, max(ts) from ob_hf group by d order by d")]
    s.close()
except Exception as exc:
    fail("source read failed: %s: %s" % (type(exc).__name__, exc))

done = set()
compact_bytes = 0
if os.path.exists(OUT):
    try:
        compact_bytes = os.path.getsize(OUT)
        c = sqlite3.connect("file:%s?mode=ro" % OUT, uri=True, timeout=8)
        done = {r[0] for r in c.execute("select distinct day from ob_feat_day")}
        c.close()
    except Exception as exc:
        fail("compact db read failed: %s: %s" % (type(exc).__name__, exc))

today = dt.datetime.now(KST).date()
due, skipped_partial = [], []
for d, max_ts in raw:
    if d in done:
        continue
    dd = dt.datetime.strptime(d, "%Y-%m-%d").date()
    if dd >= today:
        continue
    # 완결성: 5분 회차 수집이라 하루 마지막 스냅숏은 23:40~23:55 사이가 정상이다(23:30 이후면 완결일).
    #   다만 플랫폼 공백으로 하루가 일찍 끝난 날(실측 11-30 22:03)을 영원히 미루면 7일 뒤 원본과 함께
    #   사라진다 → 2일 이상 지난 날은 **부분일로도 반드시 압축**한다(커버리지를 함께 기록).
    last_hm = dt.datetime.fromtimestamp(max_ts, KST).strftime("%H:%M")
    age_days = (today - dd).days
    partial = last_hm < "23:30"
    if partial and age_days < 2:
        skipped_partial.append({"day": d, "last_snapshot_kst": last_hm, "age_days": age_days})
        continue
    # 7일 삭제까지 남은 시간
    end = int(dt.datetime.combine(dd, dt.time(23, 59, 59), KST).timestamp())
    left_h = round((end + 7 * 86400 - time.time()) / 3600.0, 1)
    due.append({"day": d, "delete_in_hours": left_h, "partial": partial,
                "last_snapshot_kst": last_hm})

facts = {"due": due, "skipped_partial": skipped_partial,
         "compacted_days": sorted(done)[-5:], "compact_db_bytes": compact_bytes,
         "compact_over_400mb": compact_bytes > 400 * 1024 * 1024}
try:
    os.makedirs("state", exist_ok=True)
    tmp = os.path.join("state", "last_check.json.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"at": dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"), **facts}, f, ensure_ascii=False)
    os.replace(tmp, os.path.join("state", "last_check.json"))
except Exception:
    pass

if due:
    print(json.dumps(facts, ensure_ascii=False))
    sys.exit(0)
sys.exit(1)
PY
