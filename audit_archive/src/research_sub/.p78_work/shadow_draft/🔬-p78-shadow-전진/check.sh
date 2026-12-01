#!/bin/sh
# 🔬 P78 Shadow 전진 — 5분마다 무과금(AI 0원) 1분봉 tick 평가. **예약 미등록 초안**.
#  규약: 정상(신호 0건 포함) exit 1(quiet) / 오류·미저장 exit 2(복구 turn)
#  실주문 없음. 시장 DB는 mode=ro. 자기 state/ 안에만 쓴다.
D=$(cd "$(dirname "$0")" && pwd)
STATE="$D/state"
mkdir -p "$STATE" 2>/dev/null || true
PY=<WORKSPACE>/.venv_research/bin/python
RUN=<WORKSPACE>/research/.p78_work/p78_shadow.py
LOG="$STATE/runner.log"
OUT="$STATE/.tick.json"
: > "$OUT" 2>/dev/null || true
DRY=""; [ "${P78_DRY:-0}" = "1" ] && DRY="--dry-run"
T0=$(date +%s)
"$PY" "$RUN" tick --markets UP,KR,US $DRY --state "$STATE" > "$OUT" 2>>"$LOG"
RC=$?
if [ $RC -ne 0 ]; then echo "$(date '+%F %T') tick_failed rc=$RC" >> "$LOG"; exit 2; fi
"$PY" - "$OUT" "$STATE" <<'PY' || exit 2
import json, sys, sqlite3, os
out, state = sys.argv[1], sys.argv[2]
lines = [l for l in open(out).read().splitlines() if l.strip().startswith("{")]
if not lines:
    print("no tick output"); sys.exit(3)
recs = [json.loads(l) for l in lines]
# 1) tick 산출 형식 확인 2) dry-run이 아니면 DB에 tick 행이 실제로 남았는지 확인
for r in recs:
    for k in ("tick_id", "market", "n_signals", "n_pattern_candidates"):
        if k not in r: print("missing", k); sys.exit(3)
if not any(r.get("dry_run") for r in recs):
    db = os.path.join(state, "p78_shadow.db")
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    n = con.execute("select count(*) from ticks where tick_id=?", (recs[0]["tick_id"],)).fetchone()[0]
    con.close()
    if n != 1: print("tick_missing"); sys.exit(3)
print("ok", sum(r["n_signals"] for r in recs), "signals")
PY
exit 1
