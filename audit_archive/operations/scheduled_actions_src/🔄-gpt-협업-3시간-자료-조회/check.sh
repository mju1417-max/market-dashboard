#!/bin/sh
# 🔄 GPT 협업 3시간 자료 조회 — 결정론적 관측(0 AI). 열린 회차에서만 drain 이 원장을 게시한다.
#
# 종료 코드
#   0  깨울 이유가 있다 (신규 원장 행 · 미완료 작업(QUEUED/RUNNING/TESTED) · 재시도 도래 · 자체 연구 시점)
#   1  아무 일 없음 (quiet, 사용량 0)
#   2  관측 실패 (수리 회차)
set -u
PYTHONDONTWRITEBYTECODE=1
export PYTHONDONTWRITEBYTECODE
DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
STATE="$DIR/state"
[ -d "$STATE" ] || mkdir -p "$STATE" 2>/dev/null
DRAIN_STATE=<WORKSPACE>/research/.fullauto/state
exec python3 <WORKSPACE>/research/fullauto/cli.py probe \
  --state "$STATE" \
  --drain-state "$DRAIN_STATE" \
  --baseline-from "$DRAIN_STATE/ledger_cursor.json" \
  --sheet-id-file "$STATE/sheet_id.json" \
  --window "4:180,16:180" \
  --self-interval-h 6 \
  --min-new-forward 20
