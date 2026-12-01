#!/bin/sh
# research/.p69_track_a/gen3/apply_gen3.sh — GEN3 당일 고/저 시드 패치 적용(승인 후 실행).
# 사용: sh research/.p69_track_a/gen3/apply_gen3.sh
# 되돌리기: sh research/.p69_track_a/gen3/rollback_gen3.sh
set -eu
WS="${1:-/workspace}"
cd "$WS"
ORIG=research/forward_tracker.py
PATCH=research/.p66_track_a/gen3_day_seed_v1.patch
BAK="research/forward_tracker.py.bak.p69.$(date -u +%Y%m%dT%H%M%SZ)"
WANT_BEFORE=7644cecb8d42c82c2d95af9e2dd06557cc95b653bad19af15b1dd00666e2b8e7
WANT_AFTER=792c0d3ee07964f7f2eca7bc7d3063fbdf3a70c7e8aab093df668b92a3faee25

before=$(sha256sum "$ORIG" | cut -d' ' -f1)
[ "$before" = "$WANT_BEFORE" ] || { echo "ABORT: 현재 원본 SHA 불일치 $before"; exit 3; }
cp -p "$ORIG" "$BAK"
echo "backup=$BAK"
git apply --check -p1 "$PATCH" || { echo "ABORT: apply --check 실패"; exit 4; }
git apply -p1 "$PATCH" || { echo "ABORT: apply 실패"; cp -p "$BAK" "$ORIG"; exit 5; }
after=$(sha256sum "$ORIG" | cut -d' ' -f1)
if [ "$after" != "$WANT_AFTER" ]; then
  echo "ABORT: 적용 후 SHA 불일치 $after → 롤백"; cp -p "$BAK" "$ORIG"; exit 6
fi
python3 -m py_compile "$ORIG" || { echo "ABORT: py_compile 실패 → 롤백"; cp -p "$BAK" "$ORIG"; exit 7; }
echo "APPLIED $after"
echo "다음: 12회 스캔률 추적  python3 research/.p69_track_a/gen3/track_gen3_scans.py --watch 12"
