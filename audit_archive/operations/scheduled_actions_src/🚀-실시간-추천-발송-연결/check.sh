#!/bin/sh
# 🚀 실시간 추천 발송 연결 — 5분 회차 (AI 호출 0, Python 전용)
#
# 계약: 정상 완료 = exit 1(quiet, AI 회차 없음) / 실행 실패 = exit 2(stderr 사유)
#       작업은 이 스크립트 안에서 끝난다(action.md 상단 참고). 실전 발송은 3중 잠금 통과 시에만.
set -u
DIR=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$DIR/state" 2>/dev/null

# 예약 check 샌드박스는 자기 state/ 밖이 읽기 전용이다 → 쓰기 경로를 전부 state/ 로 돌린다.
export REC_WORK_DIR="$DIR/state"
export REC_LIVE_DB="$DIR/state/rec_live.db"
export REC_GATE_PATH="<WORKSPACE>/research/.p84_track_b/rec_send_gate.json"
export REC_APPROVED_PATH="<WORKSPACE>/research/.p84_track_b/rec_approved_versions.json"
# 2026-12-02 P0: 이 샌드박스는 자기 state/ 밖이 읽기 전용이라 `research/forecast_ledger.py` 의 훅이
#   정본 원장(research/state/)에 쓰지 못하고 **예외를 빗면에서 삼켜** 조용히 실패했다(실측: 정본 1,476행
#   전부 origin=backfill, live_hook 0행 · 그런데 미발송 아님 — 같은 기간 신규 전조 판단 231건).
#   훅 원장을 이 액션 state/ 로 돌리고, 04시 루틴이 `forecast_ledger.py --import-spool` 로 사슬을
#   검증해 정본에 합칩니다(origin=live_hook 보존 · 멱등).
export FORECAST_LEDGER_PATH="$DIR/state/forecast_immutable_ledger.jsonl"
export FORECAST_LEDGER_ERROR_PATH="$DIR/state/forecast_ledger_errors.jsonl"
# A139 ④: 수집 완료 즉시 판정(callback)이 쓴 원장을 **읽기 전용**으로 이관하고, 같은 잠금 파일로
#   판정·발송 구간을 직렬화한다. 잠금 파일은 수집기 state/ 에만 생기며(이 샌드박스는 그 밖에 쓸 수 없다)
#   flock 은 읽기 전용 핸들로도 가능하다. 없으면 종전과 동일하게 돈다.
export REC_SURGE_CALLBACK_DB="<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/surge_callback.db"
export REC_SURGE_CALLBACK_LOCK="<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/surge_callback.lock"

cd /workspace || { echo "workspace root 없음" >&2; exit 2; }

# 60초 상한 안에서 끝나야 한다. 2026-11-28 #21914: 회차 맨 앞에 급등 진행 중 알림(최대 10초 예산)이
# 추가돼 timeout 을 45→52초로 올렸다(회차 실측 19~33초 + 알림 10초).
timeout -k 2 55 python3 research/rec_market_link.py --scheduled-round --send-mode live \
    --trigger scheduled --out "$DIR/state/last_round_detail.json" \
    > "$DIR/state/last_round.json" 2> "$DIR/state/last_error.txt"
rc=$?

if [ "$rc" -eq 124 ]; then
    STREAK=$(cat "$DIR/state/timeout_streak" 2>/dev/null || echo 0)
    STREAK=$((STREAK + 1))
    echo "$STREAK" > "$DIR/state/timeout_streak" 2>/dev/null || true
    if [ "$STREAK" -ge 3 ]; then
        echo "rec round failed rc=124 (${STREAK}회 연속): $(tail -c 400 "$DIR/state/last_error.txt" 2>/dev/null | tr '\n' ' ')" >&2
        exit 2
    fi
    exit 1
fi
if [ "$rc" -ne 0 ]; then
    echo "rec round failed rc=$rc: $(tail -c 400 "$DIR/state/last_error.txt" 2>/dev/null | tr '\n' ' ')" >&2
    exit 2
fi
echo 0 > "$DIR/state/timeout_streak" 2>/dev/null || true

# 정상 회차는 조용히 끝난다. 발송·조건 변경·철회는 파이프라인이 직접 보낸다.
exit 1
