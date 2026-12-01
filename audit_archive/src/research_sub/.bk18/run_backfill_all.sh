#!/bin/sh
# 18차 전체기간 백필 드라이버 — 5분 수집기와 겹치지 않게 백필 스크립트가 스스로 가드한다.
# 한 번 호출에 벽시계 WALL 초까지만 돌리고, 남은 마켓은 다음 호출이 체크포인트에서 이어 받는다.
WALL=${1:-260}
BUDGET=${2:-85}
T0=$(date +%s)
R=0
while :; do
  NOW=$(date +%s)
  EL=$((NOW - T0))
  [ "$EL" -ge "$WALL" ] && break
  R=$((R + 1))
  OUT=$(python3 <WORKSPACE>/research/upbit_backfill.py --backfill --window all --budget "$BUDGET" \
        --json <WORKSPACE>/research/.bk18/backfill_all_last.json 2>/dev/null)
  MP=$(printf '%s' "$OUT" | python3 -c 'import sys,json;d=json.loads(sys.stdin.read().strip().split("\n{saved")[0] if False else sys.stdin.read());print(d.get("markets_processed"))' 2>/dev/null)
  echo "round=$R elapsed=$(( $(date +%s) - T0 ))s markets_processed=$MP"
  [ "$MP" = "0" ] && { echo "no progress -> stop"; break; }
done
python3 - <<'PY'
import json, sqlite3
st = json.load(open('<WORKSPACE>/research/.bk18/backfill_state.json'))
done = [k for k in st.get('done', {}) if k.startswith('all|')]
print("checkpoint: all-window markets done =", len(done), "/ 302")
c = sqlite3.connect("file:<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db?mode=ro", uri=True)
print("db rows =", c.execute("select count(*) from candles_1m").fetchone()[0])
PY
