#!/bin/sh
# 18차 재패널 적재 드라이버: ingest_partial 이 끝날 때까지 auto_researcher 를 이어 돌린다.
LEDGER="$1"
BUDGET="${2:-32}"
MAX="${3:-20}"
i=0
while [ "$i" -lt "$MAX" ]; do
  i=$((i + 1))
  OUT=$(python3 <WORKSPACE>/research/auto_researcher.py --market upbit --db "$LEDGER" --budget "$BUDGET" --quiet 2>/dev/null | tail -1)
  ST=$(printf '%s' "$OUT" | python3 -c 'import sys,json;d=json.loads(sys.stdin.read() or "{}");print(d.get("status"),d.get("new_rows"),d.get("panel_total"),d.get("sec"))' 2>/dev/null)
  echo "run=$i $ST"
  case "$ST" in
    ingest_partial*) ;;
    *) break ;;
  esac
done
python3 - <<PY
import sqlite3, json
c = sqlite3.connect("file:$LEDGER?mode=ro", uri=True)
print("panel rows:", c.execute("select count(*) from research_panel").fetchone()[0])
print("days:", c.execute("select count(distinct day_i), min(day), max(day) from research_panel").fetchone())
print("split:", dict(c.execute("select key,value from research_meta where market='UP' and key in ('dev_start','dev_end','hold_start','hold_end','split_cycle','holdout_history','panel_generation')")))
PY
