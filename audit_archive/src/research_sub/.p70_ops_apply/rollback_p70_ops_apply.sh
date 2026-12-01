#!/bin/sh
# research/.p70_ops_apply/rollback_p70_ops_apply.sh — 제70차 4항·7항 운영 적용 즉시 원복.
#
# 되돌리는 것 (적용한 것과 정확히 같은 범위)
#   1) research/forward_tracker.py            ← backup/forward_tracker.py (SHA 7644cecb…)
#   2) research/p55_prospective_shadow_runner.py ← backup/p55_prospective_shadow_runner.py (SHA 2629233f…)
#   3) knowledge.db 의 prod_state GLOBAL/prod_markets 행 삭제 (17행 상태로 복귀)
#
# 되돌리지 않는 것: ledger(forward_trades*.json·prospective_shadow.db)는 patch 이전부터 쓰이던
#   실측 원장이다. 3번째 적용 후 새로 잡힌 GEN3 신호 3건은 이미 원장에 append 됐고 삭제하지 않는다
#   (GEN3는 알림 Off Shadow). 원장 자체를 되돌리려면 별도 판단이 필요하다.
#
# 사용: sh research/.p70_ops_apply/rollback_p70_ops_apply.sh [--dry-run]
set -eu
WS=$(cd "$(dirname "$0")/../.." && pwd)
OPS="$WS/research/.p70_ops_apply"
BK="$OPS/backup"
DB="$WS/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
DRY=0
[ "${1:-}" = "--dry-run" ] && DRY=1

echo "== backup checksums =="
sha256sum "$BK/forward_tracker.py" "$BK/p55_prospective_shadow_runner.py"

echo "== current vs target =="
sha256sum "$WS/research/forward_tracker.py" "$WS/research/p55_prospective_shadow_runner.py"

if [ "$DRY" = "1" ]; then
    echo "[dry-run] 복사·SQL 실행 생략"
    python3 - "$DB" <<'PY'
import sqlite3, sys
c = sqlite3.connect("file:%s?mode=ro" % sys.argv[1], uri=True)
print("prod_state rows:", c.execute("select count(*) from prod_state").fetchone()[0])
print("GLOBAL/prod_markets:", c.execute(
    "select value from prod_state where market='GLOBAL' and key='prod_markets'").fetchone())
PY
    exit 0
fi

cp -p "$BK/forward_tracker.py" "$WS/research/forward_tracker.py"
cp -p "$BK/p55_prospective_shadow_runner.py" "$WS/research/p55_prospective_shadow_runner.py"
python3 -m py_compile "$WS/research/forward_tracker.py"
python3 -m py_compile "$WS/research/p55_prospective_shadow_runner.py"

python3 - "$DB" <<'PY'
import sqlite3, sys
c = sqlite3.connect(sys.argv[1], timeout=30)
c.execute("PRAGMA busy_timeout=30000")
c.execute("BEGIN IMMEDIATE")
c.execute("DELETE FROM prod_state WHERE market='GLOBAL' AND key='prod_markets'")
c.commit()
print("prod_state rows after:", c.execute("select count(*) from prod_state").fetchone()[0])
print("quick_check:", c.execute("pragma quick_check").fetchone()[0])
c.close()
PY

echo "== after rollback =="
sha256sum "$WS/research/forward_tracker.py" "$WS/research/p55_prospective_shadow_runner.py"
echo "ROLLBACK_DONE"
