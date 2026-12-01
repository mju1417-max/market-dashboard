#!/bin/sh
# 🔬 P113 모멘텀(TP5/120m) Shadow — 5분마다 비거래 관측 1회차(무과금).
#
#   runner/p113_shadow.py tick --state state 1회 실행.
#   · P113 대표 승격 후보 `697beb36a7248202`(ret_from_open ≥ 3.2189% & ret60 ≥ 4.6296%)를
#     실수신 판단 시각 이후 첫 봉 시가로 진입, +5% 지정 익절 / 120분 종가 청산 / 손절 없음으로
#     전진 원장에 기록한다. 실주문·추천발송·예산집행 없음.
#   · 운영 DB(upbit_1m.db, upbit_micro.db, upbit_ob_hf.db, p108_engine.db)는 mode=ro 로만 읽고,
#     쓰기는 이 폴더의 state/ 뿐이다.
#   · 종료 코드는 1(quiet) — 정상 회차는 AI 실행을 열지 않는다.
#     사전 등록 판정 기준을 채운 회차에만 0(stdout=관측 요약), 예외·스펙 불일치는 2(수리 턴).
#     읽기 잠금(skipped_lock)은 한 번 재시도하고, 그래도 잠기면 2 로 넘긴다.
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
cd "$CHECK_DIR" || exit 2
mkdir -p state
# 회차 로그 비대 방지(1MB 초과 시 마지막 500줄만 유지)
if [ -f state/runner.err ] && [ "$(wc -c < state/runner.err)" -gt 1000000 ]; then
    tail -n 500 state/runner.err > state/runner.err.tmp 2>/dev/null && mv state/runner.err.tmp state/runner.err
fi
timeout 25 python3 runner/p113_shadow.py tick --state state >> state/runner.err 2>&1
RC=$?
if [ "$RC" -eq 2 ] && tail -n 1 state/tick.log 2>/dev/null | grep -q "status=skipped_lock"; then
    # 읽기 잠금은 정상적 경합 — 한 번만 더 시도한다(수리 턴을 열지 않는다).
    sleep 2
    timeout 25 python3 runner/p113_shadow.py tick --state state >> state/runner.err 2>&1
    RC=$?
fi
if [ "$RC" -eq 0 ]; then
    # 판정 표본 성숙(1회) — 이때만 AI 실행을 연다.
    tail -n 1 state/tick.log 2>/dev/null
    exit 0
fi
if [ "$RC" -eq 1 ]; then
    exit 1
fi
echo "p113_shadow rc=$RC" >&2
tail -n 3 state/runner.err >&2 2>/dev/null
exit 2
