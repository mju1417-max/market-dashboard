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

cd /workspace || { echo "workspace root 없음" >&2; exit 2; }

# 60초 상한 안에서 끝나야 한다. 2026-11-28 #21914: 회차 맨 앞에 급등 진행 중 알림(최대 10초 예산)이
# 추가돼 timeout 을 45→52초로 올렸다(회차 실측 19~33초 + 알림 10초).
timeout -k 2 55 python3 research/rec_market_link.py --scheduled-round --send-mode live \
    --trigger scheduled --out "$DIR/state/last_round_detail.json" \
    > "$DIR/state/last_round.json" 2> "$DIR/state/last_error.txt"
rc=$?

if [ "$rc" -ne 0 ]; then
    echo "rec round failed rc=$rc: $(tail -c 400 "$DIR/state/last_error.txt" 2>/dev/null | tr '\n' ' ')" >&2
    exit 2
fi

# 정상 회차는 조용히 끝난다. 발송·조건 변경·철회는 파이프라인이 직접 보낸다.
exit 1
