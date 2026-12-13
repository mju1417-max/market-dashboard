#!/bin/sh
# 📊 업비트 전진검증 채점 — 5분마다 무과금(AI 호출 0)으로 전진 장부 채점·체결 알림·P91 집계·대시보드 푸시.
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
# [2026-12-09] 체결 틱 수집 로그 경로는 ②-1 로그 정리 단계보다 먼저 정의한다(미정의면 `> .tmp` 를 CWD 에 쓰려다 실패).
TR_LOG="$FT_STATE/trades_hf.log"
TR_ERR="$FT_STATE/trades_hf.err"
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
    # timeout 24: 실측 재생성 비용은 6초대지만 동시 수집 회차(:05/:10)에서 18초를 넘겨
    #   연속 타임아웃(124)으로 캐시 TTL이 풀리지 않는 사례를 막기 위해 24초로 여유를 둔다.
    DASH_STATE_DIR="$FT_STATE" timeout 24 python3 \
        "$CHECK_DIR/../../research/monitor_research_20261120.py" --refresh --max-age "$RESEARCH_REFRESH_AT" --quiet \
        >> "$RESEARCH_LOG" 2>&1
    RESEARCH_RC=$?
fi

# ⓪-1 [96차 D1, 2026-11-27] P91 전진 Shadow 집계 갱신 — 공개 게시물(monitor/latest.json)의
#   `p91_shadow` 섹션이 이 파일을 읽는다. 그 파일을 쓰는 `research/p91_shadow_report.py --write` 의
#   호출자가 예약·check 어디에도 없어서 2026-11-27 13:02 산출값이 4시간(15,755초) 동안 최신인 것처럼
#   게시됐다(실제는 15건/14청산 → 20건/20청산).
#   · check 샌드박스는 자기 state/ 밖이 읽기전용이다(2026-11-27 실측: research/ 쓰기 불가,
#     다른 액션 state/ 도 불가). 그래서 research 캐시와 **같은 방식**으로 이 액션 state/ 에 사본을
#     만들고(`--out`), collab_ledger 가 DASH_STATE_DIR 사본을 먼저 읽는다.
#   · 쓰기 대상은 이 액션 state/ 뿐이고, P91 원장(state/p91_up_shadow.json)은 읽기만 한다.
#   · TTL 600초(2회차): 신호 20건 기준 실측 0.36초. 신호가 늘면 선형으로 늘어 10초 상한을 둔다.
P91_LOG="$FT_STATE/p91_report.log"
P91_STATE_JSON="$FT_STATE/p91_shadow_latest.json"
P91_TTL=${P91_TTL:-600}
P91_RC=0
P91_MTIME=$(stat -c %Y "$P91_STATE_JSON" 2>/dev/null || echo 0)
P91_AGE=$(( $(date +%s 2>/dev/null || echo 0) - P91_MTIME ))
if [ ! -f "$P91_STATE_JSON" ] || [ "$P91_AGE" -ge "$P91_TTL" ]; then
    ELAPSED_P91=$(( $(date +%s 2>/dev/null || echo 0) - T0 ))
    if [ "$ELAPSED_P91" -lt 40 ]; then
        timeout 10 python3 "$CHECK_DIR/../../research/p91_shadow_report.py" --write \
            --out "$P91_STATE_JSON" >> "$P91_LOG" 2>&1
        P91_RC=$?
    else
        P91_RC=124   # 예산 부족으로 건너뜀 — 직전 사본을 그대로 쓴다
    fi
fi

# ⓪-2 [97차 0031 감사 대응 C, 2026-11-28] 3시장 '분석 종목 수'(scan_coverage) 사본 갱신 — TTL 900초.
#   감사 3번: 공개 시장 블록에 스캔/분석 종목 필드가 **없어서** '미확인'으로 읽혔다. 그 값을
#   쓰는 `research/evaluation_summaries/scan_coverage_latest.json` 은 11-27 11:47 이후
#   13시간 넘게 갱신이 멈춰 있었다(유일한 작성자가 📉-스캔-커버리지-감시 의 **열린 실행**인데,
#   그 check 가 --no-write 이고 정상이면 실행이 열리지 않는다).
#   · check 샌드박스는 자기 state/ 밖이 읽기전용이라 research/ 정본을 직접 쓸 수 없다(P91 ⓪-1 과 같은 이유).
#     → `scan_coverage.py --light --out state/scan_coverage_latest.json` 으로 **사본**을 만든다.
#   · export_dashboard_json.scan_coverage_block 이 DASH_STATE_DIR 사본과 research 정본 중
#     as_of 가 더 새로운 것을 data/status.json·monitor/latest.json 에 싣는다(파일 1회 읽기, 추가 DB 조회 0).
#   · --light 는 KR 상세(on_time/fresh)를 생략한다: 실측 9.8초(상세) → 1.8초(경량).
#     timeout 12 + 경과 30초 가드로 5분 회차(60초 상한) 예산을 넘기지 않는다.
SCAN_LOG="$FT_STATE/scan_coverage_refresh.log"
SCAN_OUT="$FT_STATE/scan_coverage_latest.json"
SCAN_TTL=${SCAN_TTL:-900}
SCAN_RC=0
SCAN_REFRESHED=0
SCAN_MTIME=$(stat -c %Y "$SCAN_OUT" 2>/dev/null || echo 0)
SCAN_AGE=$(( $(date +%s 2>/dev/null || echo 0) - SCAN_MTIME ))
if [ ! -f "$SCAN_OUT" ] || [ "$SCAN_AGE" -ge "$SCAN_TTL" ]; then
    ELAPSED_SCAN=$(( $(date +%s 2>/dev/null || echo 0) - T0 ))
    if [ "$ELAPSED_SCAN" -lt 26 ]; then
        timeout 18 python3 "$CHECK_DIR/../../research/scan_coverage.py" --light \
            --out "$SCAN_OUT" --quiet >> "$SCAN_LOG" 2>&1
        SCAN_RC=$?
        if [ "$SCAN_RC" -eq 0 ]; then SCAN_REFRESHED=1; fi
    else
        SCAN_RC=124   # 예산 부족으로 건너뜀 — 직전 사본을 그대로 쓴다
    fi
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
        --max-runtime 3.5 >"$FT_STATE/ft_last_err.log" 2>&1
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
tail -n 200 "$P91_LOG" > "$P91_LOG.tmp" 2>/dev/null \
    && mv "$P91_LOG.tmp" "$P91_LOG" 2>/dev/null || rm -f "$P91_LOG.tmp" 2>/dev/null
tail -n 200 "$SCAN_LOG" > "$SCAN_LOG.tmp" 2>/dev/null \
    && mv "$SCAN_LOG.tmp" "$SCAN_LOG" 2>/dev/null || rm -f "$SCAN_LOG.tmp" 2>/dev/null
tail -n 400 "$TR_LOG" > "$TR_LOG.tmp" 2>/dev/null \
    && mv "$TR_LOG.tmp" "$TR_LOG" 2>/dev/null || rm -f "$TR_LOG.tmp" 2>/dev/null
tail -n 200 "$TR_ERR" > "$TR_ERR.tmp" 2>/dev/null \
    && mv "$TR_ERR.tmp" "$TR_ERR" 2>/dev/null || rm -f "$TR_ERR.tmp" 2>/dev/null

# ③ 공개 대시보드(status.json, 3개 시장 한 번에) 갱신.
#    research 갱신으로 45초 이상 썼을 때만 60초 상한 보호를 위해 건너뛴다.
ELAPSED_BEFORE_DASH=$(( $(date +%s 2>/dev/null || echo 0) - T0 ))
DASH_STREAK_FILE="$FT_STATE/dash_fail_streak"
DASH_STREAK=0
if [ -f "$DASH_STREAK_FILE" ]; then DASH_STREAK=$(cat "$DASH_STREAK_FILE" 2>/dev/null || echo 0); fi
case "$DASH_STREAK" in ''|*[!0-9]*) DASH_STREAK=0 ;; esac
DASH_RC=0
DASH_SKIP=0
if [ "$ELAPSED_BEFORE_DASH" -lt 38 ]; then
    DASH_BUDGET=$((54 - ELAPSED_BEFORE_DASH))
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

# ③-1 [97차 0031 C] 새로 만든 스캔 커버리지 사본을 공개 저장소 `research/scan_coverage_latest.json` 에 올린다.
#   15분에 1회만(방금 갱신한 회차만) 호출한다 — 내용이 같으면 커밋하지 않는다(`scan_cov_unchanged`).
#   실패는 `|| true` 로 삼킨다(다음 TTL 회차에 다시 시도). 예산: API GET+PUT 1회, timeout 8.
ELAPSED_BEFORE_SCAN_PUSH=$(( $(date +%s 2>/dev/null || echo 0) - T0 ))
if [ "$SCAN_REFRESHED" -eq 1 ] && [ "$ELAPSED_BEFORE_SCAN_PUSH" -lt 44 ]; then
    timeout 8 python3 "$CHECK_DIR/../../research/push_scan_coverage_api.py" \
        --state-dir "$FT_STATE" >> "$SCAN_LOG" 2>&1 || true
fi

# ③-2 [2026-12-09] 업비트 **공개 체결 틱** — 유동성 상위 30마켓 7일(days_ago 1~7) 소급 백필 + 상시 수집.
#   · 왜 여기인가: `⚡-업비트-호가-고빈도-수집` 은 회차 42~48초/50초로 이미 포화라 같은 창에 넣으면 rc=124 다.
#     이 액션은 평시 3~6초만 쓰므로 **맨 뒤**에 붙이고, 위 단계들이 쓴 시간을 빼고 남은 만큼만 준다(최대 20초).
#     경과 30초가 넘은 회차는 통째로 건너뛴다 — 기존 채점·알림·대시보드 예산을 절대 잡아먹지 않는다.
#   · 쓰기는 이 액션 state/ (upbit_trades_hf.db) 뿐. AI 호출 0, 업비트 trades 그룹 7/s(한도 10/s) 준수.
#   · 3회 연속 실패해야 exit 2 로 올린다(일시적 429·잠금으로 AI 턴을 열지 않는다).
TR_LOG="$FT_STATE/trades_hf.log"
TR_ERR="$FT_STATE/trades_hf.err"
TR_SUM="skip"
TR_RC=0
TR_RAN=0
STREAK_FILE="$FT_STATE/trades_streak"
STREAK_BUMPED=0
# [R58b 2026-12-10] 연속 실패 카운터는 **회차당 1회**만 올린다.
#   종전에는 수집 실패(+1)와 감시 실패(+1)가 같은 파일에 각각 더해져 한 회차에 2가 올라갔다(A292 ⑧).
bump_streak() {
    if [ "$STREAK_BUMPED" -eq 1 ]; then return 0; fi
    STREAK_BUMPED=1
    _s=$(cat "$STREAK_FILE" 2>/dev/null || echo 0)
    case "$_s" in ''|*[!0-9]*) _s=0 ;; esac
    printf '%s' "$((_s + 1))" > "$STREAK_FILE" 2>/dev/null || true
}
ELAPSED_TR=$(( $(date +%s 2>/dev/null || echo 0) - T0 ))
if [ "$ELAPSED_TR" -le 26 ]; then
    TR_RAN=1
    # 총 55초 안에서만 쓴다(플랫폼 회차 60초 상한).
    #   수집기 끝 감시(CG.audit + quick_coverage + commit)가 FUSE 부하 시 ~18초 걸릴 수 있으므로
    #   경과 26초 이하 회차만 진입하고, --budget-s 는 (남은시간 - 18, 최대 12초), 바깥 timeout 은 +18초를 준다.
    TR_REM=$((55 - ELAPSED_TR))
    TR_BUDGET=$((TR_REM - 18))
    if [ "$TR_BUDGET" -lt 6 ]; then TR_BUDGET=6; fi
    if [ "$TR_BUDGET" -gt 12 ]; then TR_BUDGET=12; fi
    TR_OUTER=$((TR_BUDGET + 18))
    : > "$TR_ERR" 2>/dev/null || true
    TR_SUM=$(timeout "$TR_OUTER" python3 "$CHECK_DIR/trades_hf_collect.py" \
        --state-dir "$FT_STATE" --budget-s "$TR_BUDGET" --rate 7 --quiet 2>>"$TR_ERR")
    TR_RC=$?
    if [ -z "$TR_SUM" ]; then TR_SUM="rc=$TR_RC"; fi
    printf '%s\t%s\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)" "$TR_SUM" >> "$TR_LOG" 2>/dev/null || true
    if [ "$TR_RC" -eq 0 ]; then
        printf '0' > "$STREAK_FILE" 2>/dev/null || true
    else
        bump_streak
    fi
fi

# ③-3 [R58·R58b] 분 단위 커버리지 감시 — **읽기 전용**. 커서(bf_done)가 아니라 데이터를 보고 판정한다.
#   · 전역 + 마켓별(유니버스 30마켓, 1분봉 volume>0 대조)을 같은 모듈이 판정한다.
#   · [R58b] 수집기가 돈 회차는 **건너뛴다** — 수집기 끝 감사가 같은 일을 해서 같은 결과를 두 줄 남겼다(A292 ⑥).
#     이 블록은 수집 단계가 예산으로 skip 된 회차의 보험이다.
#   · [R58b] 감시 exit 3(감시 예외)·timeout(124)도 실패로 센다(A292 ⑦ — 종전엔 rc=2 만 streak).
#   · 모듈이 없으면 **fail-closed**: 감시 없이 조용히 넘기지 않는다.
CG_RC=0
# [R58b] 수집기가 예산 때문에 감시를 건너뛰었으면(`guard=skip`) 이 회차는 여기서 감시한다.
case "$TR_SUM" in *"guard=skip"*) TR_RAN=0 ;; esac
if [ "$TR_RAN" -eq 1 ]; then
    printf '%s\t%s\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)" \
        "skip collector_ran trades[$TR_SUM]" >> "$FT_STATE/coverage_guard.log" 2>/dev/null || true
elif [ -f "$CHECK_DIR/coverage_guard.py" ]; then
    ELAPSED_CG=$(( $(date +%s 2>/dev/null || echo 0) - T0 ))
    if [ "$ELAPSED_CG" -le 34 ]; then
        CG_SUM=$(timeout 16 python3 "$CHECK_DIR/coverage_guard.py" --state-dir "$FT_STATE" \
            --window-h 6 --min-gap 3 --market-window-h 2 2>>"$TR_ERR")
        CG_RC=$?
        if [ -z "$CG_SUM" ]; then CG_SUM="rc=$CG_RC"; fi
        printf '%s\t%s\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)" "$CG_SUM" \
            >> "$FT_STATE/coverage_guard.log" 2>/dev/null || true
        if [ "$CG_RC" -ne 0 ]; then
            bump_streak
            TR_RC=2
        fi
    else
        printf '%s\t%s\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)" \
            "skip elapsed=${ELAPSED_CG}s" >> "$FT_STATE/coverage_guard.log" 2>/dev/null || true
    fi
else
    CG_RC=3
    echo "coverage_guard.py 없음 — 커버리지 감시 불가(fail-closed)" >&2
    printf '%s\t%s\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)" \
        "MISSING coverage_guard.py" >> "$FT_STATE/coverage_guard.log" 2>/dev/null || true
    bump_streak
    TR_RC=2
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
# [96차 D1] P91 집계 사본의 나이를 항상 남긴다 — 낡음이 사후에 보이게 한다.
P91_MTIME_END=$(stat -c %Y "$P91_STATE_JSON" 2>/dev/null || echo 0)
P91_AGE_END=$(( $(date +%s 2>/dev/null || echo 0) - P91_MTIME_END ))
STATE="$STATE p91=${P91_AGE_END}s/ttl${P91_TTL}s"
if [ "$P91_RC" -ne 0 ]; then STATE="$STATE p91rc=$P91_RC"; fi
P91_STALE_ALERT=0
if [ ! -f "$P91_STATE_JSON" ] || [ "$P91_AGE_END" -gt 1800 ]; then
    P91_STALE_ALERT=1
    STATE="$STATE p91-STALE"
fi
# [97차 0031 C] 분석 종목 수 사본의 나이도 항상 남긴다 — 낡음이 사후에 보이게 한다.
SCAN_MTIME_END=$(stat -c %Y "$SCAN_OUT" 2>/dev/null || echo 0)
SCAN_AGE_END=$(( $(date +%s 2>/dev/null || echo 0) - SCAN_MTIME_END ))
STATE="$STATE scan=${SCAN_AGE_END}s/ttl${SCAN_TTL}s"
if [ "$SCAN_RC" -ne 0 ]; then STATE="$STATE scanrc=$SCAN_RC"; fi
SCAN_STALE_ALERT=0
if [ ! -f "$SCAN_OUT" ] || [ "$SCAN_AGE_END" -gt 3600 ]; then
    SCAN_STALE_ALERT=1
    STATE="$STATE scan-STALE"
fi
if [ -n "$FT_FAIL" ]; then STATE="ft-fail($FT_FAIL)"; fi
if [ "$DASH_RC" -ne 0 ]; then STATE="$STATE dash=$DASH_RC(streak=$DASH_STREAK)"; fi
# [2026-12-09] 체결 틱 수집 상태·연속 실패를 하트비트에 남긴다(침묵 실패 방지).
TR_STREAK=0
if [ -f "$FT_STATE/trades_streak" ]; then TR_STREAK=$(cat "$FT_STATE/trades_streak" 2>/dev/null || echo 0); fi
case "$TR_STREAK" in ''|*[!0-9]*) TR_STREAK=0 ;; esac
STATE="$STATE trades[$TR_SUM]"
if [ "$CG_RC" -ne 0 ]; then STATE="$STATE cg=$CG_RC"; fi
if [ "$TR_STREAK" -gt 0 ]; then STATE="$STATE trades_streak=$TR_STREAK"; fi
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
# [2026-12-09] 체결 틱 수집이 3회 연속 실패하면 실제 오류로 올린다(1~2회는 조용히 넘긴다).
if [ "$TR_STREAK" -ge 3 ] && [ "$RC" -ne 2 ]; then
    echo "trades_hf 3회 연속 실패 (streak=$TR_STREAK) — 마지막: $TR_SUM" >&2
    tail -n 3 "$TR_ERR" >&2 2>/dev/null
    RC=2
fi
# [96차 D1] P91 집계 사본이 30분 넘게 갱신되지 않으면 실제 오류로 올린다(3 TTL).
#   한두 회차 실패는 조용히 넘긴다 — 일시적 DB 잠금으로 AI 턴을 열지 않는다.
if [ "$P91_STALE_ALERT" -eq 1 ]; then
    echo "p91_shadow_latest 미갱신 ${P91_AGE_END}s (rc=$P91_RC, ttl=${P91_TTL}s) — 게시 p91_shadow 가 낡는다" >&2
    tail -n 3 "$P91_LOG" >&2 2>/dev/null
    RC=2
fi
# [97차 0031 C] 분석 종목 수 사본이 1시간(4 TTL) 넘게 갱신되지 않으면 실제 오류로 올린다.
#   한두 회차 실패는 조용히 넘긴다 — 게시물은 직전 사본으로도 값을 유지한다.
if [ "$SCAN_STALE_ALERT" -eq 1 ]; then
    echo "scan_coverage_latest 사본 미갱신 ${SCAN_AGE_END}s (rc=$SCAN_RC, ttl=${SCAN_TTL}s) — 게시 scan_coverage 가 낡는다" >&2
    tail -n 3 "$SCAN_LOG" >&2 2>/dev/null
    RC=2
fi
exit "$RC"
