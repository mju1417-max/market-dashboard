#!/bin/sh
# 89차 P0-2 수정안의 TTL 조건만 떼어 검증한다(실제 refresh 호출 없음).
FT_STATE="$1"
T0=$(date +%s)
RESEARCH_CACHE="$FT_STATE/monitor_research_20261120.json"
RESEARCH_TTL=${RESEARCH_TTL:-1200}
CACHE_MTIME=$(stat -c %Y "$RESEARCH_CACHE" 2>/dev/null || echo 0)
CACHE_AGE=$(( $(date +%s) - CACHE_MTIME ))
if [ ! -f "$RESEARCH_CACHE" ] || [ "$CACHE_AGE" -ge "$RESEARCH_TTL" ]; then
    echo "REFRESH age=${CACHE_AGE}s ttl=${RESEARCH_TTL}s"
else
    echo "SKIP age=${CACHE_AGE}s ttl=${RESEARCH_TTL}s"
fi
