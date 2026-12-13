#!/bin/sh
# 🌟 P123 v3 UP 3종 전진 Shadow — 15분마다 1회차(무과금 · AI 호출 0).
#
#   research/p123_v3/shadow_up_v3.py tick --state state 1회 실행.
#   · 판단봉 = 이미 끝난 마지막 1시간봉. 업비트 공개 60분봉(확정 봉)만 받는다(요청 135회/판단, 초당 6.5 상한).
#   · 유의·상폐 가드(2026-12-13): 판단 회차에 시장 코드·공지 목록을 1회 조회해(KST 403 시 캐시)
#     투자유의·거래지원 종료 종목의 **신규 진입만** SKIP_WARNING_DELIST 로 막는다(기존 포지션 불변).
#   · U_AB(V0·V1) 독립 Shadow(2026-12-13, epoch PICKLE-APPLY-UP-UAB-SHADOW-20261213-01): 같은 tick 안에서
#     별도 원장(state/uab_shadow_ledger.json)·별도 가상 5슬롯으로 U_AB 를 관측한다. 기존 원장·포지션 불변,
#     U_AB 신규 진입에도 같은 유의·상폐 가드를 적용. 요약은 상태 JSON 의 `uab_shadow` 키에 있다.
#   · 원천(research/.p119/bars.db)은 mode=ro 로만 읽고, 쓰기는 이 폴더 state/ 뿐이다.
#   · 주문·추천 발송·텔레그램 없음(관측 전용). 원장은 state/shadow_ledger_up_v3.json.
#   · timeout 56s(플랫폼 상한 60s) — 실측 무거운 회차 29~40s, 조용한 회차 0.3s.
#   · 종료 코드: 0 새 신호·청산(회차 열림) / 1 조용 / 2 관측 실패(수리 턴).
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
cd "$CHECK_DIR" || exit 2
mkdir -p state
RUNNER=<WORKSPACE>/research/p123_v3/shadow_up_v3.py
if [ ! -f "$RUNNER" ]; then
    echo "runner not found: $RUNNER" >&2
    exit 2
fi
# 회차 로그 비대 방지(500KB 초과 시 마지막 300줄만 유지)
if [ -f state/runner.err ] && [ "$(wc -c < state/runner.err)" -gt 500000 ]; then
    tail -n 300 state/runner.err > state/runner.err.tmp 2>/dev/null && mv state/runner.err.tmp state/runner.err
fi
timeout 56 python3 "$RUNNER" tick --state state > state/last_tick.out 2>> state/runner.err
RC=$?
if [ "$RC" -eq 0 ]; then
    cat state/last_tick.out 2>/dev/null
    rm -f state/last_tick.out
    exit 0
fi
rm -f state/last_tick.out
if [ "$RC" -eq 1 ]; then
    exit 1
fi
echo "shadow_up_v3 rc=$RC" >&2
tail -n 3 state/runner.err >&2 2>/dev/null
exit 2
