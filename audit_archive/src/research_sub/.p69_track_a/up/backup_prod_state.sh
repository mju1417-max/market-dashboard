#!/bin/sh
# research/.p69_track_a/up/backup_prod_state.sh — 적용 전 백업(승인 후 실행)
# 사용: sh research/.p69_track_a/up/backup_prod_state.sh
set -eu
WS="${1:-/workspace}"
DB="$WS/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
OUT="$WS/research/.p69_track_a/up/backup"
TS=$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p "$OUT"
python3 - "$DB" "$OUT/knowledge_pre_p69_$TS.db" "$OUT/prod_state_pre_p69_$TS.json" <<'PY'
import json, sqlite3, sys
src, dst, js = sys.argv[1], sys.argv[2], sys.argv[3]
s = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
d = sqlite3.connect(dst)
s.backup(d)
d.close()
rows = [dict(zip(("market", "key", "value", "updated_at"), r))
        for r in s.execute("select market,key,value,updated_at from prod_state order by market,key")]
s.close()
open(js, "w", encoding="utf-8").write(json.dumps(rows, ensure_ascii=False, indent=1))
print("backup_db=%s" % dst)
print("backup_state=%s rows=%d" % (js, len(rows)))
PY
