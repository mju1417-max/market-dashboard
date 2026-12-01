#!/bin/sh
# 📊 업비트 전진검증 채점 — 5분마다 무과금(AI 호출 0)으로 전진 장부 채점·체결 알림·대시보드 푸시.
#
# 2026-11-19 수집 액션에서 분리:
#   수집(📈-업비트-모의투자-분석/check.sh)은 45초 예산의 1분봉 수집·모의투자 정산·정기 텔레그램
#   직송만 맡고, 이 액션이 전진검증 트랙 채점 + 체결/청산 이벤트 알림 + 공개 대시보드(status.json)
#   푸시를 맡는다. 두 액션 모두 5분 주기(60초 상한 안에서 여유 확보).
#
# 2026-11-19 3순위 세대교체:
#   · UPBIT_S1(1승 4패 -6.35%) 폐기 → 장부는 state/archive/로 보관, 여기서 돌리지 않는다.
#   · UP_ZVOL_GATE(거래대금 Z≥2.5 & 5분 +1%, 일 10건) 신규 Shadow 트랙 투입.
#   · UPBIT_GEN3는 알림 Off Shadow로 계속 기록(진입·정산은 이 액션만 한다).
#
# 장부 소유권: 장부(forward_trades*.json)와 이벤트 기준선(telegram_reporter.json)은 이 액션의
#   state/에 쓴다 — check.sh는 자기 state/ 밖에 쓸 수 없다(샌드박스 읽기전용). 1분봉 DB는
#   수집 액션의 state/를 **읽기만** 한다(--db).
#
# 종료코드 규약(27차 P0-F 정정): 0=AI 호출(이상), 1=조용한 정상(quiet), 2=실제 오류.
#   이전에는 어떤 경우에도 exit 1 이라 'ft-fail'·푸시 실패가 조용히 삼켜졌다. 이제는
#   실제 오류를 2로 끝내고, 이상은 heartbeat 줄에 상태로 함께 남긴다. AI 호출 0 목표는 그대로다.

CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
UPBIT_STATE="$CHECK_DIR/../📈-업비트-모의투자-분석/state"
FT_STATE="$CHECK_DIR/state"
T0=$(date +%s 2>/dev/null || echo 0)
mkdir -p "$FT_STATE" 2>/dev/null || true

# ⓪ [89차 P0-2 수정안] research 캐시 TTL 갱신을 회차 **맨 앞**으로 옮긴다.
#   종전 ②-1 은 ①·②(트랙 채점·텔레그램) 뒤에 있었고 `ELAPSED_NOW<15` 일 때만 돌아서,
#   회차가 15초를 넘기면 갱신을 통째로 건너뛰었다. 그 결과 실효 갱신 간격이 30~65분이 되어
#   게시물의 research 캐시 나이가 1,200초를 넘는 일이 흔했다(2026-11-26: 176회 중 77회 >1,200초,
#   최대 3,653초). TTL 을 **상한**으로 만들려면 갱신이 다른 단계의 소요에 좌우되면 안 된다.
#   비용은 TTL 이 지난 회차에만 발생하고(20분에 1회), 푸시 예산은 아래 ③이 경과시간으로 줄인다.
RESEARCH_LOG="$FT_STATE/research_refresh.log"
RESEARCH_RC=0
RESEARCH_CACHE="$FT_STATE/monitor_research_20261120.json"
RESEARCH_TTL=${RESEARCH_TTL:-1200}
# [89차 P0-2 보정] 갱신 **트리거**는 TTL 보다 한 회차(300초) 이르게 둔다.
#   갱신은 5분 회차에서만 일어나므로 TTL(1200초)에 그대로 트리거하면 낡은 캐시가
#   최대 1,200+300=1,500초까지 게시된다(그 자체가 지시 위반). 트리거를 900초로 두면
#   게시되는 캐시 나이의 상한이 1,200초가 된다. `_SEC` 는 모니터 스크립트의 max_age 로도 넘긴다.
RESEARCH_REFRESH_AT=${RESEARCH_REFRESH_AT:-$((RESEARCH_TTL - 300))}
CACHE_MTIME=$(stat -c %Y "$RESEARCH_CACHE" 2>/dev/null || echo 0)
CACHE_AGE=$(( $(date +%s 2>/dev/null || echo 0) - CACHE_MTIME ))
if [ ! -f "$RESEARCH_CACHE" ] || [ "$CACHE_AGE" -ge "$RESEARCH_REFRESH_AT" ]; then
    # timeout 18: 실측 재생성 비용은 2~4초지만 원장 잠금·동시 수집 회차에서 12초를 넘긴 실측이
    #   있었다(2026-11-26 19:46·19:47 research=124). 12초는 종전 문서의 상한(4~14초)보다 짧다.
    DASH_STATE_DIR="$FT_STATE" timeout 18 python3 \
        "$CHECK_DIR/../../research/monitor_research_20261120.py" --refresh --max-age "$RESEARCH_REFRESH_AT" --quiet \
        >> "$RESEARCH_LOG" 2>&1
    RESEARCH_RC=$?
fi

# ① 전진검증 트랙 채점 — 각 최대 3.5초. 실패해도 나머지를 계속 돌린다.
#    UPBIT_S1은 2026-11-19 폐기(장부는 state/archive/forward_trades_upbit_s1_archived_20261119.json).
FT_FAIL=""
# 30차 P0-B: 읽기 전용 채점기는 수집기가 게시한 **완성된 복제본**을 먼저 쓴다(신선도 30분 이내).
#  복제본이 없거나 오래됐거나 manifest 가 어긋나면 기존처럼 원본 DB 로 폴백한다(오늘보다 나빠지지 않게).
UPBIT_DB="$UPBIT_STATE/upbit_1m.db"
RESOLVED_DB=$(timeout 5 python3 "$CHECK_DIR/../../research/wal_replica.py" --resolve "$UPBIT_DB" \
    --max-age 3600 --quiet 2>/dev/null) || RESOLVED_DB=""
case "$RESOLVED_DB" in
    *upbit_1m.replica.db) UPBIT_DB="$RESOLVED_DB" ;;
esac
case "$UPBIT_DB" in *replica*) DB_SRC="replica" ;; *) DB_SRC="source" ;; esac
for TRACK in UP_ZVOL_GATE UPBIT_GEN2 UPBIT_GEN3; do
    timeout 15 python3 "$CHECK_DIR/../../research/forward_tracker.py" --track "$TRACK" \
        --state-dir "$FT_STATE" --db "$UPBIT_DB" \
        --max-runtime 3.5 >/dev/null 2>&1
    RC=$?
    if [ "$RC" -ne 0 ]; then FT_FAIL="$FT_FAIL $TRACK=$RC"; fi
done

# ② 새 체결·청산만 짧게 텔레그램(새 이벤트가 없으면 reporter가 1로 조용히 끝난다).
timeout 20 python3 "$CHECK_DIR/../../research/telegram_reporter.py" --market upbit \
    --events-only --state-dir "$FT_STATE" >/dev/null 2>&1
TG_RC=$?

# ②-1 [89차] research 캐시 갱신은 ⓪으로 이동했다(위). 여기서는 로그만 정리한다.
tail -n 300 "$RESEARCH_LOG" > "$RESEARCH_LOG.tmp" 2>/dev/null \
    && mv "$RESEARCH_LOG.tmp" "$RESEARCH_LOG" 2>/dev/null || rm -f "$RESEARCH_LOG.tmp" 2>/dev/null

# ③ 공개 대시보드(status.json, 3개 시장 한 번에) 갱신.
#    research 갱신으로 45초 이상 썼을 때만 60초 상한 보호를 위해 건너뛴다.
ELAPSED_BEFORE_DASH=$(( $(date +%s 2>/dev/null || echo 0) - T0 ))
DASH_STREAK_FILE="$FT_STATE/dash_fail_streak"
DASH_STREAK=0
if [ -f "$DASH_STREAK_FILE" ]; then DASH_STREAK=$(cat "$DASH_STREAK_FILE" 2>/dev/null || echo 0); fi
case "$DASH_STREAK" in ''|*[!0-9]*) DASH_STREAK=0 ;; esac
DASH_RC=0
DASH_SKIP=0
if [ "$ELAPSED_BEFORE_DASH" -lt 45 ]; then
    DASH_BUDGET=$((57 - ELAPSED_BEFORE_DASH))
    if [ "$DASH_BUDGET" -gt 25 ]; then DASH_BUDGET=25; fi
    DASH_STATE_DIR="$FT_STATE" DASH_EXPORT_LOG="$FT_STATE/dashboard_export.log" \
        timeout "$DASH_BUDGET" python3 "$CHECK_DIR/../../research/push_dashboard_api.py" >/dev/null 2>&1
    DASH_RC=$?
    if [ "$DASH_RC" -eq 0 ]; then
        DASH_STREAK=0
    else
        DASH_STREAK=$((DASH_STREAK + 1))
    fi
    printf '%s' "$DASH_STREAK" > "$DASH_STREAK_FILE" 2>/dev/null || true
else
    DASH_SKIP=1
fi

# ④ 무과금 하트비트 1줄(시각<TAB>상태<TAB>소요초) — 수집 액션과 같은 형식.
NOW=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$((NOW - T0))
if [ "$ELAPSED" -lt 0 ]; then ELAPSED=0; fi
TS=$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null) || TS="unknown KST"
LOG="$FT_STATE/check_heartbeat.log"
STATE="quiet"
if [ "$TG_RC" -eq 0 ]; then STATE="tg-sent"; fi
STATE="$STATE db=$DB_SRC"
# [89차] research 캐시 나이를 항상 하트비트에 남긴다 — TTL 초과가 사후에 보이게 한다.
CACHE_MTIME_END=$(stat -c %Y "$RESEARCH_CACHE" 2>/dev/null || echo 0)
CACHE_AGE_END=$(( $(date +%s 2>/dev/null || echo 0) - CACHE_MTIME_END ))
STATE="$STATE cache=${CACHE_AGE_END}s/ttl${RESEARCH_TTL}s(refresh@${RESEARCH_REFRESH_AT}s)"
if [ "$RESEARCH_RC" -ne 0 ]; then STATE="$STATE research=$RESEARCH_RC"; fi
if [ -n "$FT_FAIL" ]; then STATE="ft-fail($FT_FAIL)"; fi
if [ "$DASH_RC" -ne 0 ]; then STATE="$STATE dash=$DASH_RC(streak=$DASH_STREAK)"; fi
# 매시 00분 회차에 로그를 2,000줄로 줄인다(무한 증가 방지).
MIN=$(TZ=Asia/Seoul date '+%M' 2>/dev/null) || MIN="00"
if [ "$MIN" = "00" ]; then
    tail -n 2000 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null || rm -f "$LOG.tmp" 2>/dev/null
fi
printf '%s\t%s\t%ss\n' "$TS" "$STATE" "$ELAPSED" >> "$LOG" 2>/dev/null || true

# 실제 오류만 2로 끝낸다 — 트랙 채점 실패, 텔레그램 오류(2 이상), 대시보드 3회 연속 실패.
RC=1
if [ -n "$FT_FAIL" ]; then RC=2; fi
if [ "$TG_RC" -gt 1 ]; then RC=2; fi
if [ "$DASH_STREAK" -ge 3 ]; then RC=2; fi
exit "$RC"
