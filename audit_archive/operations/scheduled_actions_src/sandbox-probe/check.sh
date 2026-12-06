#!/bin/sh
# 일회성 샌드박스 쓰기 범위 확인용. 결과를 stdout 에 남기고 exit 1(quiet).
D=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$D/state" 2>/dev/null
out=""
if printf x > "$D/state/probe_own.txt" 2>/dev/null; then out="$out own=yes"; else out="$out own=no"; fi
if printf x > "<WORKSPACE>/scheduled-actions/🚀-실시간-추천-발송-연결/state/__probe_write.txt" 2>/dev/null; then
    out="$out tgt=yes"; rm -f "<WORKSPACE>/scheduled-actions/🚀-실시간-추천-발송-연결/state/__probe_write.txt" 2>/dev/null
else out="$out tgt=no"; fi
if printf x > /tmp/__probe_write.txt 2>/dev/null; then out="$out tmp=yes"; else out="$out tmp=no"; fi
if printf x > <WORKSPACE>/research_isolated/alert_compact_20261206/__probe_write.txt 2>/dev/null; then
    out="$out research=yes"; rm -f <WORKSPACE>/research_isolated/alert_compact_20261206/__probe_write.txt 2>/dev/null
else out="$out research=no"; fi
if [ -e /tmp/.upbit_candle_bucket ]; then out="$out bucketfile=yes"; else out="$out bucketfile=no"; fi
echo "PROBE$out"
exit 1
