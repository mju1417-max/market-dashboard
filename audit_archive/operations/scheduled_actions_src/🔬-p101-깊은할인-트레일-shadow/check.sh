#!/bin/sh
# 🔬 P101 깊은할인 트레일12 Shadow — 5분마다 비거래 관측 1회차(무과금).
#
#   runner/p101_deep_disc_trail12_shadow.py tick --state state 1회 실행.
#   · upbit 1분봉 DB·bar_receipts 는 mode=ro 로만 읽고, 쓰기는 이 폴더의 state/ 뿐이다.
#   · 관측값은 state/p101_deep_disc_trail12_shadow.json 에만 남고, 사용자·외부로 아무것도 보내지 않는다.
#   · 종료 코드는 정상이면 항상 1(quiet) — AI 실행을 열지 않는다.
#     전진 표본이 성숙한 회차에만 0(stdout=관측 요약)으로 열고, 예외만 2(수리 턴)로 남긴다.
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
cd "$CHECK_DIR" || exit 2
mkdir -p state
# 회차 로그 비대 방지(1MB 초과 시 마지막 500줄만 유지)
if [ -f state/runner.err ] && [ "$(wc -c < state/runner.err)" -gt 1000000 ]; then
    tail -n 500 state/runner.err > state/runner.err.tmp 2>/dev/null && mv state/runner.err.tmp state/runner.err
fi
timeout 20 python3 runner/p101_deep_disc_trail12_shadow.py tick --state state >> state/runner.err 2>&1
RC=$?
if [ "$RC" -eq 0 ]; then
    # 전진 표본 성숙(1회) — 이때만 AI 실행을 연다.
    tail -n 1 state/tick.log 2>/dev/null
    exit 0
fi
if [ "$RC" -eq 1 ]; then
    exit 1
fi
echo "p101_deep_disc_trail12_shadow rc=$RC" >&2
tail -n 3 state/runner.err >&2 2>/dev/null
exit 2
