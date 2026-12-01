#!/bin/sh
# research/.p73_work/rollback_p73_kr.sh — 제73차 KR rotate 저장경로 패치 롤백
#
# 하는 일(그것만 한다):
#   research/.p73_work/backup/ 에 보관한 **패치 이전 원본 전체**를
#   research/production_connected.py · research/research_universe.py 로 되돌리고
#   SHA-256 이 원본값과 일치하는지 확인한다.
#
# 하지 않는 일:
#   · knowledge.db·유니버스 캐시·prod_universe_*.json·예약 정의·전략/주문 코드는 건드리지 않는다.
#   · 패치가 적용되지 않은 상태에서 실행해도 원본과 같은 파일을 덮어쓸 뿐이다(무해).
#
# 사용:  sh research/.p73_work/rollback_p73_kr.sh            # 실제 롤백
#        sh research/.p73_work/rollback_p73_kr.sh --dry-run  # 무엇을 할지 출력만
#
# 종료코드: 0 성공/드라이런, 1 백업 없음·SHA 불일치(롤백 실패), 2 인자 오류
set -eu

WS=<WORKSPACE>
WORK="$WS/research/.p73_work"
BK="$WORK/backup"
A="$WS/research/production_connected.py"
B="$WS/research/research_universe.py"
SHA_A=91d11ad75093a261d550bb7257294d179e4ec213ed692c509f44b9b19bf1de76
SHA_B=2676effcbab617fa3cb90da1d0993646bc9c82c978c69ce36ac5ca473d54fbf4
APPLIED_A=96e4b90f6ee958f815c8c556686fb54a5256ee6e8f29a3c3225b0f37b383c441
APPLIED_B=359d9e5e4b1f3a49831dcb54cf43d8682d70503019ad67442c994edde37b9998

DRY=0
case "${1:-}" in
  "") : ;;
  --dry-run) DRY=1 ;;
  *) echo "usage: $0 [--dry-run]" >&2; exit 2 ;;
esac

for f in "$BK/production_connected.py.before" "$BK/research_universe.py.before"; do
  [ -f "$f" ] || { echo "ROLLBACK_FAIL missing_backup $f" >&2; exit 1; }
done

echo "now   production_connected.py $(sha256sum "$A" | cut -d' ' -f1)"
echo "now   research_universe.py    $(sha256sum "$B" | cut -d' ' -f1)"
echo "want  production_connected.py $SHA_A"
echo "want  research_universe.py    $SHA_B"

if [ "$DRY" = 1 ]; then
  echo "DRY-RUN: would copy backup -> research/ (2 files), then py_compile"
  echo "DRY-RUN: knowledge.db / universe_cache / prod_universe_*.json / 전략·주문 코드는 손대지 않음"
  exit 0
fi

cp -p "$BK/production_connected.py.before" "$A"
cp -p "$BK/research_universe.py.before" "$B"

GA=$(sha256sum "$A" | cut -d' ' -f1)
GB=$(sha256sum "$B" | cut -d' ' -f1)
if [ "$GA" != "$SHA_A" ] || [ "$GB" != "$SHA_B" ]; then
  echo "ROLLBACK_FAIL sha_mismatch after=$GA,$GB" >&2
  exit 1
fi

if command -v python3 >/dev/null 2>&1; then
  python3 -m py_compile "$A" "$B" || { echo "ROLLBACK_FAIL py_compile" >&2; exit 1; }
fi

echo "ROLLBACK_OK restored original SHAs ($GA, $GB)"
