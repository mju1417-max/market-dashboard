#!/bin/sh
# 🔬 GEN3 2×2(−15%·24h) Shadow — 5분마다 비거래 관측 1회차(무과금).
#
#   runner/gen3_2x2_shadow.py tick --state state 1회 실행.
#   · 전진 원장(forward_trades_gen3.json)은 읽지도 않고, upbit 1분봉 DB·호가 DB 는 mode=ro 로만 읽는다.
#     쓰기는 이 폴더의 state/ 뿐이다.
#   · 관측값은 state/gen3_2x2_shadow.json 에만 남고 사용자·외부로 아무것도 보내지 않는다.
#   · 종료 코드는 1(quiet) — 정상 회차는 AI 실행을 열지 않는다.
#     판정 표본이 성숙한 회차에만 0(stdout=관측 요약), 예외·연속 잠금은 2(수리 턴).
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
cd "$CHECK_DIR" || exit 2
mkdir -p state
# 회차 로그 비대 방지(1MB 초과 시 마지막 500줄만 유지)
if [ -f state/runner.err ] && [ "$(wc -c < state/runner.err)" -gt 1000000 ]; then
    tail -n 500 state/runner.err > state/runner.err.tmp 2>/dev/null && mv state/runner.err.tmp state/runner.err
fi
timeout 40 python3 runner/gen3_2x2_shadow.py tick --state state >> state/runner.err 2>&1
RC=$?
if [ "$RC" -eq 0 ]; then
    # 판정 표본 성숙(1회) — 이때만 AI 실행을 연다.
    tail -n 1 state/tick.log 2>/dev/null
    exit 0
fi
if [ "$RC" -eq 1 ]; then
    exit 1
fi
echo "gen3_2x2_shadow rc=$RC" >&2
tail -n 3 state/runner.err >&2 2>/dev/null
exit 2
