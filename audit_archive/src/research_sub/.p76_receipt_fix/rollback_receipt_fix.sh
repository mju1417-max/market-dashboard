#!/bin/sh
# rollback_receipt_fix.sh — 76차 P0(bar_receipts 영수증 매칭) 수정 롤백.
#
#   sh research/.p76_receipt_fix/rollback_receipt_fix.sh --dry-run   # 무엇을 할지 출력만(파일 무변경)
#   sh research/.p76_receipt_fix/rollback_receipt_fix.sh             # 실제 롤백
#
# 동작: research/production_connected.py 를 수정 전 원본(.before)으로 되돌리고
#        SHA256 을 원본 기록(original_sha256.json)과 대조해 확인한다.
# 경계: 이 스크립트가 건드리는 파일은 research/production_connected.py **하나뿐**이다.
#        수집 DB·모의매매·동결 전략·예약 파일(action.md/check.sh)·원장은 건드리지 않는다.
set -u

HERE=$(cd "$(dirname "$0")" && pwd)
RES=$(cd "$HERE/.." && pwd)
TARGET="$RES/production_connected.py"
BEFORE="$HERE/production_connected.py.before"
SHA_BEFORE="96e4b90f6ee958f815c8c556686fb54a5256ee6e8f29a3c3225b0f37b383c441"
DRY=0
[ "${1:-}" = "--dry-run" ] && DRY=1

sha() { sha256sum "$1" 2>/dev/null | cut -d' ' -f1; }

if [ ! -f "$BEFORE" ]; then echo "ERROR: 원본 백업이 없습니다: $BEFORE" >&2; exit 2; fi
CUR=$(sha "$TARGET")
BSHA=$(sha "$BEFORE")

echo "[rollback_receipt_fix] dry_run=$DRY"
echo "  target      : $TARGET"
echo "  current sha : ${CUR:-<missing>}"
echo "  backup sha  : ${BSHA:-<missing>} (기대 $SHA_BEFORE)"
echo "  patch       : $HERE/bar_receipts_join.patch (reverse: patch -R)"

if [ "$BSHA" != "$SHA_BEFORE" ]; then
    echo "ERROR: 백업 SHA 가 기록과 다릅니다 — 롤백 중단(원본 훼손 의심)" >&2
    exit 3
fi

if [ "$DRY" = "1" ]; then
    if [ "$CUR" = "$SHA_BEFORE" ]; then
        echo "  판정: 이미 원본 상태(수정 적용 전) — 롤백 불필요"
    else
        echo "  판정: 수정 적용 상태 → 위 백업으로 덮어쓰고 SHA 를 대조한다(파일은 아직 변경하지 않음)"
    fi
    echo "  (dry-run: 아무 파일도 바꾸지 않았습니다)"
    exit 0
fi

if [ "$CUR" = "$SHA_BEFORE" ]; then
    echo "  이미 원본 상태 — 변경 없음"
    exit 0
fi

cp -p "$BEFORE" "$TARGET.rollback_tmp" || { echo "ERROR: 임시 복사 실패" >&2; exit 4; }
mv "$TARGET.rollback_tmp" "$TARGET" || { echo "ERROR: 교체 실패" >&2; exit 5; }
NEW=$(sha "$TARGET")
echo "  롤백 후 sha : $NEW"
if [ "$NEW" = "$SHA_BEFORE" ]; then
    echo "  OK: 원본 SHA 일치 — 롤백 완료"
    exit 0
fi
echo "ERROR: SHA 불일치 — 수동 확인 필요" >&2
exit 6
