#!/bin/sh
# 🔬 P78 Shadow 전진 — 5분마다 무과금(AI 0원)으로 동결 3버전을 1분봉으로 평가·정산한다.
#
# 규약
#   · 정상 회차(신규 신호 0건·확정 청산 0건 포함): exit 1 (quiet). AI 를 깨우지 않는다(비용 0).
#   · DB 읽기 실패는 1·2회 연속이면 '검증 이월'(scan_status=DB_READ_DEFERRED)로 남기고 quiet 로 둔다
#     (P82-READPATH-V1). 같은 시장 연속 3회에서만 러너가 error 를 붙여 기존 장애 경보(exit 2)가 된다.
#   · 장중 정체: 스캔 가능한 시장(UP 24h·KR 09:00–15:30·US 09:30–16:00 ET)의 **마지막 정상 tick** 이
#     STAGNATION_SEC 보다 오래되면 exit 2. 장외(휴장)는 SESSION_GATE_CLOSED 상태·사유만 남기고 quiet.
#   · 오류(runner 비정상 종료·이번 회차 tick 미저장·출력 파싱 실패·stagnation): exit 2 → 복구 turn.
#   · 텔레그램 직송: 새 예측(슬롯 통과)·만료(EXPIRED_NO_FILL)·새 확정 청산이 있을 때만 runner 안에서
#     바로 보낸다(AI 호출 0). 머리표 [전진검증 중 · 실험 후보 (비거래)].
#   · 쓰기는 자기 state/ 안에서만. 시장 1분봉 DB는 read-only 로만 읽는다.
#     라이브 DB 는 mode=ro 로만 열고 immutable=1 을 쓰지 않는다(고정 스냅숏에만 허용).
#   · 실주문·실거래·예산 변경 0. 동결 파라미터 변경 0(바꾸려면 새 버전 JSON 만).
#
# 실행 기록: state/check_heartbeat.log — 예약시각·실제시작·종료·소요·지연·결과·구분집계 1줄/회차
D=$(cd "$(dirname "$0")" && pwd)
STATE="$D/state"
mkdir -p "$STATE" 2>/dev/null || true
LOG="$STATE/runner.log"
OUT="$STATE/.tick.json"
: > "$OUT" 2>/dev/null || true
PYTHONDONTWRITEBYTECODE=1
export PYTHONDONTWRITEBYTECODE

# 예약 시각(meta.next_run_at)·실제 시작(meta.last_started_run_at) 차이 — 실행 전 대기 초과 관측.
# 스케줄러는 시작 시 next_run_at 을 "다음 회차"로 이미 옮겨 놓는다(주기 5분). 그래서 이번 회차의
# 예약시각은 next_run_at - 300 이고, 지연 = 실제시작 - 예약시각 이다. 수동 `scheduled-action check`
# 회차는 meta 를 갱신하지 않으므로 지연을 -1(측정 제외)로 둔다.
SCHED=$(python3 - "$D" <<'PY' 2>/dev/null || echo "0 0 -1 1"
import datetime, json, sys, time
EVERY_S = 300
now = time.time()
try:
    m = json.load(open(sys.argv[1] + "/meta.json", encoding="utf-8"))
except Exception:
    print("0 0 -1 1"); raise SystemExit
def ep(s):
    try:
        return int(datetime.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp())
    except Exception:
        return 0
nr, st = ep(m.get("next_run_at")), ep(m.get("last_started_run_at"))
manual = 1 if (not st or abs(now - st) > 150) else 0
delay = (int(now - nr) if (nr and not manual) else -1)
print(nr, st, delay, manual)
PY
)
START=$(date +%s 2>/dev/null || echo 0)

timeout 52 python3 "$D/runner/p79_shadow.py" tick --markets UP,KR,US \
    --state "$STATE" --max-sec 38 --origin scheduled_auto >> "$OUT" 2>> "$LOG"
RC=$?
[ -f "$OUT" ] && cat "$OUT" >> "$LOG" 2>/dev/null || true

# 로그 회전(최근 600줄)
if [ -f "$LOG" ]; then
    tail -n 600 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null \
        || rm -f "$LOG.tmp" 2>/dev/null
fi

END=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$(( END - START ))

if [ $RC -ne 0 ]; then
    printf 'shadow-tick FAILED rc=%s elapsed=%ss — state/runner.log 확인\n' "$RC" "$ELAPSED" >&2
    python3 - "$STATE" "$SCHED" "$START" "$END" "$ELAPSED" "$RC" "runner_rc=$RC" <<'PY' 2>/dev/null || true
import datetime, json, os, sys
state, sched, start, end, elapsed, rc, reason = sys.argv[1:8]
nr, st, delay, manual = (sched.split() + ["0", "0", "-1", "1"])[:4]
rec = dict(at=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
           scheduled=(int(nr) if nr.isdigit() else None), started=int(start), ended=int(end),
           elapsed_s=int(elapsed), sched_delay_s=int(delay or -1), outcome="alarm",
           reason=reason, runner_rc=int(rc))
try:
    with open(os.path.join(state, "check_heartbeat.log"), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
except OSError:
    pass
PY
    exit 2
fi

# 이번 회차 검증: 시장별 tick 산출 3줄(UP·KR·US)이 있고 오류가 없어야 한다.
#   + 장중 정체(마지막 정상 tick 경과) 점검 + 회차 기록 1줄.
python3 - "$OUT" "$STATE" "$START" "$END" "$ELAPSED" "$SCHED" "$RC" <<'PY' || exit 2
import datetime, json, os, sqlite3, sys, time

out, state, t0, t1, elapsed, sched, rc = sys.argv[1:8]
KST = datetime.timezone(datetime.timedelta(hours=9))
STAGNATION_SEC = {"UP": 900, "KR": 900, "US": 1200}


def parse_kst(s):
    try:
        return int(datetime.datetime.strptime(str(s)[:19], "%Y-%m-%d %H:%M:%S")
                   .replace(tzinfo=KST).timestamp())
    except Exception:
        return 0


def market_open(market, now):
    utc = datetime.datetime.fromtimestamp(now, datetime.timezone.utc)
    hm = utc.hour * 60 + utc.minute
    if market == "UP":
        return True
    if market == "KR":
        return 9 * 60 <= hm < 15 * 60 + 30
    # 미국 정규장(ET). 서머타임(3~10월)에는 13:30–20:00 UTC, 그 외 14:30–21:00 UTC.
    dst = 3 <= utc.month <= 10
    o, c = (13 * 60 + 30, 20 * 60) if dst else (14 * 60 + 30, 21 * 60)
    return o <= hm < c


recs = []
for line in open(out, encoding="utf-8", errors="replace"):
    line = line.strip()
    if not line.startswith("{"):
        continue
    try:
        d = json.loads(line)
    except Exception:
        continue
    if "market" in d:
        recs.append(d)
markets = {r["market"] for r in recs}
# 2026-12-03 DOT01: 실패 사유를 **시장 단위로 분리**한다. 종전에는 한 시장만 실패해도
#   회차 전체를 exit 3 으로 끊어 다른 시장의 tick·신호 통계를 하트비트에도 남기지 못했다.
#   · missing  : tick 자체가 없는 시장(러너가 죽었거나 출력이 잘림) → 실제 실패
#   · hard_err : DB_READ_DEFERRED 가 아닌 오류 → 실제 실패
#   · deferred : DB 읽기 이월이 연속 임계(3회)에 닿은 경보 — 다른 시장 결과는 보존하고 사유만 남긴다
ALL_MARKETS = ("UP", "KR", "US")
missing = [m for m in ALL_MARKETS if m not in markets]
hard_err = [(r.get("market"), str(r.get("error"))[:160]) for r in recs
            if r.get("error") and not str(r["error"]).startswith("DB_READ_DEFERRED")]
deferred_err = sorted({r.get("market") for r in recs
                       if str(r.get("error") or "").startswith("DB_READ_DEFERRED")})
if len(markets) < 3:
    print("missing market tick output: present=%s missing=%s" % (sorted(markets), missing),
          file=sys.stderr)
    sys.exit(3)
if hard_err:
    print("market error:", hard_err, file=sys.stderr)
    sys.exit(3)

db = os.path.join(state, "p78_shadow.db")
if not os.path.exists(db):
    print("ledger missing", db, file=sys.stderr)
    sys.exit(3)
con = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
n = 0
for r in recs:
    if r.get("error"):
        continue
    row = con.execute("SELECT COUNT(*) FROM ticks WHERE tick_id=?", (r.get("tick_id"),)).fetchone()[0]
    n += row
    if row != 1:
        print("tick row missing:", r.get("tick_id"), file=sys.stderr)
        con.close()
        sys.exit(3)

now = int(time.time())
# 플랫폼 정지(사용량 소진 등) 뒤 첫 회차는 '정체'가 아니라 '재개'다 — 경보하지 않고 사유만 남긴다.
#   직전 회차가 15분보다 오래되면 이번 회차는 재개 회차로 본다(정체 판정은 직전 회차가 방금 돈 경우만).
prev_max = con.execute(
    "SELECT MAX(run_at) FROM ticks WHERE tick_id NOT IN (%s)"
    % ",".join("?" * len(recs)), tuple(r.get("tick_id") for r in recs if r.get("tick_id"))).fetchone()[0]
prev_age = (now - parse_kst(prev_max)) if prev_max else None
resume_after_pause = bool(prev_age is not None and prev_age > 900)
stagnation = []
for m, limit in STAGNATION_SEC.items():
    if resume_after_pause:
        break
    if not market_open(m, now):
        continue
    row = con.execute(
        "SELECT MAX(run_at) FROM ticks WHERE market=? AND (errors IS NULL OR errors='') "
        "AND COALESCE(scan_status,'') <> 'DB_READ_DEFERRED'", (m,)).fetchone()
    last = parse_kst(row[0]) if row and row[0] else 0
    age = now - last if last else None
    if age is None or age > limit:
        stagnation.append(dict(market=m, last_ok_age_s=age, limit_s=limit))

hour_ago = (datetime.datetime.now(KST) - datetime.timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
q = lambda s, a=(): con.execute(s, a).fetchone()[0]
deferred = q("SELECT COUNT(*) FROM ticks WHERE scan_status='DB_READ_DEFERRED' AND run_at>=?", (hour_ago,))
fallback = q("SELECT COUNT(*) FROM ticks WHERE note LIKE '%db_fallback%' AND run_at>=?", (hour_ago,))
dbstate = [dict(market=r[0], consec=r[1], last_error=r[2], last_mode=r[3], first_ok=r[4])
           for r in con.execute("SELECT market,consecutive_fail,last_error,last_mode,"
                                "first_ok_after_fail_at FROM db_read_state")]
sig = q("SELECT COUNT(*) FROM signals")
ex = q("SELECT COUNT(*) FROM exits")
nt = q("SELECT COUNT(*) FROM notified WHERE sent_at IS NOT NULL")
qp = q("SELECT COUNT(*) FROM notified WHERE sent_at IS NULL")
con.close()

if stagnation:
    print("stagnation:", stagnation, file=sys.stderr)
    ok = False
elif deferred_err:
    # DB 읽기 이월이 연속 임계에 닿은 시장만 경보 — 다른 시장의 tick·신호 값은 그대로 남긴다.
    print("db_read_deferred alarm:", deferred_err, file=sys.stderr)
    ok = False
else:
    ok = True

nr, st, delay, manual = (sched.split() + ["0", "0", "-1", "1"])[:4]
el = int(elapsed)
reason = ("resume_after_pause" if resume_after_pause
          else ("db_read_deferred:%s" % ",".join(deferred_err) if deferred_err
                else ("ok" if ok else "stagnation")))
rec = dict(at=datetime.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
           scheduled=(int(nr) if nr.isdigit() else None), started=int(t0), ended=int(t1),
           elapsed_s=el, sched_delay_s=int(delay or -1),
           run_source=("manual" if manual == "1" else "scheduled"),
           outcome=("ok" if ok else "alarm"),
           timeout=("mid_run_timeout" if el >= 45 else None),
           deferred_1h=deferred, fallback_1h=fallback, resume_after_pause=resume_after_pause,
           prev_round_age_s=(int(prev_age) if prev_age is not None else None),
           markets=sorted(markets), db_read=dbstate, stagnation=stagnation,
           deferred_alarm=deferred_err,
           ticks=n, signals=sig, exits=ex, notified=nt, queued=qp, reason=reason)
try:
    with open(os.path.join(state, "check_heartbeat.log"), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
except OSError:
    pass
if len(open(os.path.join(state, "check_heartbeat.log"), encoding="utf-8").readlines()) > 600:
    lines = open(os.path.join(state, "check_heartbeat.log"), encoding="utf-8").readlines()[-400:]
    open(os.path.join(state, "check_heartbeat.log"), "w", encoding="utf-8").writelines(lines)

print("ok ticks=%d markets=%d signals=%d exits=%d notified=%d queued=%d deferred_1h=%d fallback_1h=%d elapsed=%ss"
      % (n, len(markets), sig, ex, nt, qp, deferred, fallback, el))
sys.exit(0 if ok else 3)
PY
exit 1
