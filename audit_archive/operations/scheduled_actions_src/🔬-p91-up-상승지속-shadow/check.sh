#!/bin/sh
# 🔬 P91 UP 상승 지속 Shadow 전진 — 5분마다 비거래 관측 1회차(무과금).
#
#   runner/p91_up_shadow.py tick --state state 1회 실행.
#   · upbit_1m.db 는 mode=ro 로만 읽고, 쓰기는 이 폴더의 state/ 뿐이다.
#   · 신호·체결·청산은 모두 state/p91_up_shadow.json 에 남고, 사용자·외부로 아무것도 보내지 않는다.
#   · 종료 코드는 항상 1(quiet) — AI 실행을 열지 않는다. 예외만 2(수리 턴).
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
cd "$CHECK_DIR" || exit 2
timeout 50 python3 runner/p91_up_shadow.py tick --state state >> state/runner.err 2>&1
RC=$?
if [ "$RC" -eq 0 ]; then
    # 판정 표본 성숙(1회) — 이때만 AI 실행을 연다.
    tail -n 1 state/tick.log 2>/dev/null
    exit 0
fi
if [ "$RC" -eq 1 ]; then
    exit 1
fi
echo "p91_up_shadow rc=$RC" >&2
tail -n 3 state/runner.err >&2 2>/dev/null
exit 2
