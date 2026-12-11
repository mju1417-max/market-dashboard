#!/bin/sh
# 🔄 GPT 협업 3시간 자료 조회 — 결정론적 관측(0 AI). 열린 회차에서만 drain 이 원장을 게시한다.
#
# 종료 코드
#   0  깨울 이유가 있다 (신규 원장 행 · 미완료 작업(QUEUED/RUNNING/TESTED) · 재시도 도래 · 자체 연구 시점)
#   1  아무 일 없음 (quiet, 사용량 0)
#   2  관측 실패 (수리 회차)
#
# A141 [피클 연구] 감시(2026-12-06):
#   probe 뒤에 research/mars_monitor.py tick 을 0원 Python 으로 1회 돌린다.
#   · 3시간마다 [피클 연구] 상태 보고(별도 제목·독립 중복키)와 중요 이벤트(성과/장애/정체/복구)를 보낸다.
#   · 감시 실패는 check 판정(exit code)을 바꾸지 않는다. drain 동작도 건드리지 않는다.
#   · 신규 예약·AI 회차·API 수집량 증가 없음.
set -u
PYTHONDONTWRITEBYTECODE=1
export PYTHONDONTWRITEBYTECODE
DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
STATE="$DIR/state"
[ -d "$STATE" ] || mkdir -p "$STATE" 2>/dev/null
DRAIN_STATE=<WORKSPACE>/research/.fullauto/state
timeout 40 python3 <WORKSPACE>/research/fullauto/cli.py probe \
  --state "$STATE" \
  --drain-state "$DRAIN_STATE" \
  --baseline-from "$DRAIN_STATE/ledger_cursor.json" \
  --sheet-id-file "$STATE/sheet_id.json" \
  --window "4:180,16:180" \
  --self-interval-h 24 \
  --min-new-forward 20
RC=$?
if [ "$RC" -eq 124 ]; then
  echo "probe timeout (40s) deferred to next cycle" >&2
  RC=1
fi
# A141: 감시·보고(0원). 어떤 실패도 위 판정을 덮어쓰지 않는다.
timeout 10 python3 <WORKSPACE>/research/mars_monitor.py tick --quiet >/dev/null 2>&1 || true
exit "$RC"
