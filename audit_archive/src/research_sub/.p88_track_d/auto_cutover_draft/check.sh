#!/bin/sh
# 88차 트랙D — UP·US DB 자동 절체 초안 (등록 전, --dry 로만 확인)
# 실제 등록은 승인 후. 이 파일은 아직 어떤 예약에도 연결되어 있지 않다.
set +e
DIR=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$DIR/../.." && pwd)
W="$ROOT/research/.p88_track_d"
US_STATE="$ROOT/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
UP_STATE="$ROOT/scheduled-actions/📈-업비트-모의투자-분석/state"
DRY=1
[ "$1" = "--run" ] && DRY=0

DECIDE=$(python3 - "$W" "$US_STATE" "$UP_STATE" <<'PY'
import json, os, sqlite3, sys
W, US, UP = sys.argv[1:4]
CAP = 536870912
def ro(p): 
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=30); c.execute("pragma busy_timeout=30000"); return c
out = {"decisions": {}}
# UP
p = f"{UP}/upbit_1m.db"; st = os.stat(p); c = ro(p)
days = [r[0] for r in c.execute("select distinct substr(ts_kst,1,10) d from candles_1m order by d")]
per = {r[0]: r[1] for r in c.execute("select substr(ts_kst,1,10) d, count(*) from candles_1m group by d")}
rows = c.execute("select count(*) from candles_1m").fetchone()[0]; c.close()
bpr = st.st_size / rows; rpd = sum(per[d] for d in days[-7:]) / 7; mib_day = rpd * bpr / 1048576
up = {"pct": st.st_size / CAP * 100, "days_to_cap": (CAP - st.st_size) / 1048576 / mib_day if mib_day else None}
up["trigger"] = up["pct"] >= 80 or (up["days_to_cap"] or 99) <= 3
# 회차 유휴
try:
    with open(f"{UP}/check_heartbeat.log","rb") as f:
        f.seek(0,2); size=f.tell(); f.seek(max(0,size-1500)); last=f.read().decode("utf-8","replace").strip().splitlines()[-1]
    from datetime import datetime, timezone, timedelta
    t = datetime.strptime(last.split("\t")[0].replace(" KST",""), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone(timedelta(hours=9)))
    up["idle_sec"] = (datetime.now(tz=timezone(timedelta(hours=9))) - t).total_seconds()
except Exception:
    up["idle_sec"] = None
up["wal_bytes"] = os.path.getsize(p + "-wal") if os.path.exists(p + "-wal") else 0
up["window_ok"] = bool((up["idle_sec"] or 0) >= 45 and up["wal_bytes"] == 0
                       and not os.path.exists(p + "-journal"))
out["decisions"]["UP"] = up
# US
p = f"{US}/us_1m.db"; st = os.stat(p); c = ro(p)
sess = {r[0]: r[1] for r in c.execute("select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d")}
rows = c.execute("select count(*) from candles_1m").fetchone()[0]; c.close()
bpr = st.st_size / rows; trading = [d for d in sorted(sess) if sess[d] > 100000][-3:]
ps = sum(sess[d] for d in trading) / max(1, len(trading))
us = {"pct": st.st_size / CAP * 100, "sessions_to_cap": (CAP - st.st_size) / (ps * bpr) if ps else None}
us["trigger"] = us["pct"] >= 80 or (us["sessions_to_cap"] or 99) <= 2
sys.path.insert(0, f"{os.path.dirname(W)}")
try:
    import us_market_calendar as cal
    from datetime import datetime, timezone
    in_sess, gate = cal.gate(datetime.now(timezone.utc))
    us["in_session"], us["gate"] = in_sess, gate.get("kind")
except Exception as e:
    us["in_session"] = True; us["gate"] = f"unknown:{type(e).__name__}"
us["aux"] = [e for e in ("-journal", "-wal", "-shm") if os.path.exists(p + e)]
us["window_ok"] = bool(not us["in_session"] and not us["aux"])
out["decisions"]["US"] = us
print(json.dumps(out))
PY
)
echo "$DECIDE"
ANY=$(python3 - "$DECIDE" <<'PY'
import json, sys
d = json.loads(sys.argv[1])["decisions"]
print(",".join(k for k, v in d.items() if v.get("trigger") and v.get("window_ok")))
PY
)
if [ -z "$ANY" ]; then
    exit 1   # quiet — 트리거 없음
fi
if [ "$DRY" = "1" ]; then
    echo "DRY: would run cutover for $ANY"
    exit 1
fi
# ── 승인 후 이 아래가 실제로 돈다 ─────────────────────────────────────────────
case ",$ANY," in
  *,US,*)  if [ "$(python3 -c "import json;print(json.loads('''$DECIDE''')['decisions']['US']['trigger'])")" = "True" ]; then
             python3 "$W/p88_cutover.py" --state-dir "$US_STATE" --tag auto --phase run --execute \
               --prod-approval "${P88_APPROVAL:-}" || exit 2
           fi ;;
esac
case ",$ANY," in
  *,UP,*)  if [ "$(python3 -c "import json;print(json.loads('''$DECIDE''')['decisions']['UP']['trigger'])")" = "True" ]; then
             python3 "$W/p88_d2_up_split.py" --state-dir "$UP_STATE" --tag auto --phase run \
               --prod-approval "${P88_APPROVAL:-}" --force-gate || exit 2
           fi ;;
esac
# 첫 신규 봉 검증은 다음 회차에서 확인하는 별도 단계(첫 회차 후 15분 뒤 재평가)로 남긴다.
python3 "$W/p88_d8_policy.py" >/dev/null 2>&1
exit 1
