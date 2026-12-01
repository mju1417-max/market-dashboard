#!/bin/sh
# 🔬 UP 시간대 Shadow 전진 — 5분마다 무과금(AI 0원)으로 A(기존)/B(09~13시 진입 차단)를 관측한다.
#
# 규약
#   · 정상 회차(신규 신호 0건·체결 0건 포함): exit 1 (quiet). AI 를 깨우지 않는다(비용 0).
#   · 오류(runner 비정상 종료·이번 회차 tick 미저장·GEN3 원장 정체): exit 2 → 복구 turn.
#   · 신호는 기존 GEN3 전진 원장을 읽기 전용으로 읽는다. 신호를 새로 만들지 않는다.
#   · 차단 신호도 대조용으로 기록하고, 알림은 새 이벤트가 있을 때만 발송한다(전진검증 중 · 비거래).
#   · 쓰기는 자기 state/ 안에서만. 1분봉 DB·GEN3 원장은 read-only.
#   · 실주문·실거래·예산 변경 0. 동결 규칙 변경 0(바꾸려면 새 버전 JSON + 승인).
D=$(cd "$(dirname "$0")" && pwd)
STATE="$D/state"
mkdir -p "$STATE" 2>/dev/null || true
LOG="$STATE/runner.log"
OUT="$STATE/.tick.json"
SRC="<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"
DB="<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
: > "$OUT" 2>/dev/null || true
PYTHONDONTWRITEBYTECODE=1
export PYTHONDONTWRITEBYTECODE

T0=$(date +%s 2>/dev/null || echo 0)
timeout 48 python3 "$D/runner/time_gate_shadow.py" tick --state "$STATE" \
    --source "$SRC" --db "$DB" --max-sec 30 >> "$OUT" 2>> "$LOG"
RC=$?
[ -f "$OUT" ] && cat "$OUT" >> "$LOG" 2>/dev/null || true

# 로그 회전(최근 600줄)
if [ -f "$LOG" ]; then
    tail -n 600 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null \
        || rm -f "$LOG.tmp" 2>/dev/null
fi

NOW=$(date +%s 2>/dev/null || echo 0)
if [ "$RC" -ne 0 ]; then
    printf 'time-gate-shadow FAILED rc=%s elapsed=%ss — state/runner.log 확인\n' "$RC" "$(( NOW - T0 ))" >&2
    exit 2
fi

# 이번 회차 검증: tick 행이 저장돼 있고 status 응답이 정상이어야 한다.
python3 - "$OUT" "$STATE" "$T0" <<'PY' || exit 2
import json, os, sqlite3, sys
out, state, t0 = sys.argv[1], sys.argv[2], int(sys.argv[3])
rec = None
for line in open(out, encoding="utf-8", errors="replace"):
    line = line.strip()
    if line.startswith("{") and "tick_id" in line:
        try:
            rec = json.loads(line)
        except Exception:
            pass
if rec is None:
    print("tick output missing/parse failed", file=sys.stderr)
    sys.exit(3)
if rec.get("errors"):
    print("tick errors:", rec.get("errors"), file=sys.stderr)
    sys.exit(3)
db = os.path.join(state, "time_gate_shadow.db")
if not os.path.exists(db):
    print("ledger missing", db, file=sys.stderr)
    sys.exit(3)
con = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
row = con.execute("SELECT COUNT(*) FROM ticks WHERE tick_id=?", (rec.get("tick_id"),)).fetchone()[0]
if row != 1:
    print("tick row missing:", rec.get("tick_id"), file=sys.stderr)
    con.close()
    sys.exit(3)
n_sig = con.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
n_open = con.execute("SELECT COUNT(*) FROM orders WHERE state='OPEN'").fetchone()[0]
n_closed = con.execute("SELECT COUNT(*) FROM orders WHERE state='CLOSED'").fetchone()[0]
n_blk = con.execute("SELECT COUNT(*) FROM blocks").fetchone()[0]
# 84차: 발송 큐는 '시험 채널 점검(probe_test)'만 센다. 내부 기록(tick_internal)은 큐가 아니다.
try:
    q = con.execute("SELECT COUNT(*) FROM notify WHERE sent_at IS NULL AND kind='probe_test'").fetchone()[0]
    n_int = con.execute("SELECT COUNT(*) FROM notify WHERE kind='tick_internal'").fetchone()[0]
    pre = con.execute("SELECT COUNT(*) FROM orders WHERE pre_reg=1 AND state='CLOSED'").fetchone()[0]
    post = con.execute("SELECT COUNT(*) FROM orders WHERE (pre_reg=0 OR pre_reg IS NULL) AND state='CLOSED'").fetchone()[0]
except sqlite3.OperationalError:
    q, n_int, pre, post = -1, -1, -1, -1
eq = (rec.get("equity_pct") or {})
con.close()
print("ok ticks=%s signals=%d open=%d closed=%d blocked=%d queued=%d internal=%d "
      "closed_pre=%d closed_post=%d equity A=%s%% B=%s%%"
      % (rec.get("tick_id"), n_sig, n_open, n_closed, n_blk, q, n_int, pre, post,
         eq.get("A"), eq.get("B")))
PY
exit 1
