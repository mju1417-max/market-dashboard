#!/bin/sh
# 🕒 KR 1시간봉 스윙 통합 Shadow — 15분마다 1회차(무과금 · AI 호출 0).
#
#   runner/kr_1h_swing_shadow.py tick --state state 1회 실행.
#   · P119 KR 1h DB(research/.p119/bars.db)는 mode=ro 로만 읽고, 증분 봉은 이 폴더의 state/overlay.db 에만 쓴다.
#   · 실주문·추천 발송·텔레그램은 없다. 관측값은 state/kr_1h_swing_shadow.json 에만 남는다.
#   · 장외·주말에는 네트워크를 쓰지 않고 즉시 계산만 한다.
#   · 종료 코드: 정상 1(quiet, AI 실행 없음) / 전진 표본이 성숙해 판정할 때만 0 /
#               예외·수집 실패 누적·데이터 2영업일 정체면 2(수리 턴).
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
cd "$CHECK_DIR" || exit 2
mkdir -p state
# 회차 로그 비대 방지(1MB 초과 시 마지막 400줄만 유지)
if [ -f state/runner.err ] && [ "$(wc -c < state/runner.err)" -gt 1000000 ]; then
    tail -n 400 state/runner.err > state/runner.err.tmp 2>/dev/null && mv state/runner.err.tmp state/runner.err
fi
timeout 50 python3 runner/kr_1h_swing_shadow.py tick --state state > state/last_tick.out 2>> state/runner.err
RC=$?
# 지수(^KS11) 봉 결측/지연 경보 — 러너가 **실제 결측일 때만** 남기는 1줄(정상이면 파일이 없다).
# 이 경우 지수 규칙(주력·DEEP5·MLP_A)은 신호가 0건이 되므로 "신호 없음"과 구별해야 한다.
if [ -f state/idx_health.txt ]; then
    echo "경고: 지수 봉 결측/지연 — 지수 조건 규칙(주력·DEEP5·MLP_A)은 신호 0건일 수 있다" >&2
    cat state/idx_health.txt >&2 2>/dev/null
fi
if [ "$RC" -eq 0 ]; then
    cat state/last_tick.out 2>/dev/null
    rm -f state/last_tick.out
    exit 0
fi
rm -f state/last_tick.out
if [ "$RC" -eq 1 ]; then
    exit 1
fi
echo "kr_1h_swing_shadow rc=$RC" >&2
tail -n 3 state/runner.err >&2 2>/dev/null
exit 2
