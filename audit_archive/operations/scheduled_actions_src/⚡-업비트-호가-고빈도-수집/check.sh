#!/bin/sh
# ⚡ 업비트 호가 고빈도 수집 — 회차 1번에 /v1/orderbook 전종목을 13초 간격 4번(≈39초 커버).
#  · AI 호출 0: 이 스크립트는 어떤 경우에도 회차(사용량)를 열지 않는다. 정상·부분실패 모두 exit 1.
#  · 예외 하나: **3회 연속 전멸**(15분간 스냅숏 0개)이면 exit 2로 수리 회차를 연다(무성 정지 방지).
#  · 60초 상한: python 내부 마감 44초 + timeout 50초. 마지막 스냅숏(39초) 뒤 정리·로그는 1초 미만.
#    (2026-12-08 실측: 4번째 스냅숏 회수가 6.2초까지 늘어 46초 timeout 에 걸린 회차가 있었다 → 50초로 늘림)
#  · 2026-12-08 수리(A262 결함 A): 회차가 timeout 으로 잘려 stdout 이 비면 `--mark-fail` 로
#    fail_streak 을 올린다. 종전엔 비어 있는 출력에서 streak=0 을 읽어 전멸이어도 수리가 안 열렸다.
#  · 2026-12-08 수리(A262 결함 B): 보관 정리는 하루 1회 **별도 회차**로 뺐다(`--prune-due` → `--prune-only`).
#    수집 회차 안에서 하던 `DELETE` 는 26초/12.6만 행(실측)이라 회차 60초에 못 들어갔고,
#    그 회차가 timeout 으로 잘리면 정리 자체가 영영 돌지 않았다(12-05 04:03 이후 중단).
set -u
DIR=$(cd "$(dirname "$0")" && pwd)
STATE="$DIR/state"
mkdir -p "$STATE" 2>/dev/null || true
T0=$(date +%s 2>/dev/null || echo 0)
NOWSTAMP=$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)

# ── 0) 보관 정리 회차인가 (하루 1회·파일 320MiB 초과·실패 재시도 2시간 간격) ──────────
DUE=$(timeout -k 1 5 python3 "$DIR/hf_ob_collect.py" --prune-due --state-dir "$STATE" --quiet \
        2>>"$STATE/hf_ob.err" | head -n 1)
if [ "${DUE:-0}" = "1" ]; then
    # 정리 회차는 스냅숏을 안 받으므로 60초 상한을 거의 다 쓴다(실측 38.5초 — 재구축+검증).
    OUT=$(timeout -k 2 52 python3 "$DIR/hf_ob_collect.py" --prune-only --state-dir "$STATE" \
            --retain-days 7 --budget-s 50 --quiet 2>>"$STATE/hf_ob.err")
    RC=$?
    if [ -z "$OUT" ]; then
        # 정리가 잘렸다: 시도 시각만 남기고(재시도 2시간 간격) heartbeat 에 표시한다.
        timeout -k 1 4 python3 "$DIR/hf_ob_collect.py" --mark-fail --fail-reason prune_timeout \
            --state-dir "$STATE" --quiet >/dev/null 2>&1 || true
        LB="prune-timeout"
    else
        LB="prune-rc=$RC $OUT"
    fi
    NOW=$(date +%s 2>/dev/null || echo 0)
    printf '%s\tprune\t%ss\t%s\n' "$NOWSTAMP" "$(( NOW - ${T0:-$NOW} ))" "$LB" \
        >> "$STATE/check_heartbeat.log" 2>/dev/null || true
    exit 1                      # 정리 회차는 스냅숏이 없는 게 정상 — 사용량을 열지 않는다
fi

# ── 1) 수집 회차 ─────────────────────────────────────────────────────────────
OUT=$(timeout -k 2 50 python3 "$DIR/hf_ob_collect.py" \
        --state-dir "$STATE" --budget-s 44 --spacing 13 --snapshots 4 --quiet \
        2>>"$STATE/hf_ob.err")
RC=$?
NOW=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$(( NOW - ${T0:-$NOW} ))

if [ -z "$OUT" ]; then
    # 강제종료(48초 상한)·즉사 — 출력이 없다. 실패 연속 횟수를 대신 올린다(침묵 실패 방지).
    OUT=$(timeout -k 1 4 python3 "$DIR/hf_ob_collect.py" --mark-fail --fail-reason "timeout_50s" \
            --state-dir "$STATE" 2>>"$STATE/hf_ob.err")
    [ -n "$OUT" ] || OUT="{}"
fi

# 종료코드: 스냅숏이 하나라도 저장됐으면 0, 전멸이면 1.
#   전멸이 streak 3 이상으로 이어질 때만 2로 올려 수리 회차를 연다(그 전에는 조용히 넘긴다).
PARSED=$(printf '%s' "$OUT" | python3 -c 'import sys,json
try:
    d = json.load(sys.stdin) or {}
    print("%d %s" % (int(d.get("fail_streak") or 0), "true" if d.get("ok") else "false"))
except Exception:
    print("0 false")' 2>/dev/null) || PARSED="0 false"
STREAK=${PARSED%% *}
RUNOK=${PARSED##* }
EXIT=1
if [ "$RC" -eq 0 ]; then
    EXIT=1
elif [ "${STREAK:-0}" -ge 3 ]; then
    EXIT=2
    printf '%s check failed %s runs in a row\n' "$NOWSTAMP" "$STREAK" >&2
    printf '%s\n' "$OUT" >&2
fi

HB_STATE=quiet
if [ "$EXIT" -eq 2 ]; then HB_STATE="rc=2"; fi
LB_STATE="ok"
if [ "$RC" -ne 0 ]; then
    # 데이터·요약이 남았으면 실패가 아니라 "늦게 끝남"(timeout 이 종료코드만 바꾼 경우).
    if [ "${RUNOK:-false}" = "true" ]; then LB_STATE="late(rc=$RC)"; else LB_STATE="fail"; fi
fi
if [ -z "$STREAK" ]; then STREAK=0; fi
if [ "$STREAK" -gt 0 ] 2>/dev/null; then LB_STATE="$LB_STATE(streak=$STREAK)"; fi
printf '%s\t%s\t%ss\t%s\n' \
    "$NOWSTAMP" "$HB_STATE" "${ELAPSED}" "$LB_STATE $OUT" \
    >> "$STATE/check_heartbeat.log" 2>/dev/null || true

# 로그 무한 증가 방지 — 매시 00분 회차에 2,000줄로 줄인다.
if [ "$(TZ=Asia/Seoul date '+%M' 2>/dev/null)" = "00" ]; then
    tail -n 2000 "$STATE/check_heartbeat.log" > "$STATE/check_heartbeat.log.tmp" 2>/dev/null \
        && mv "$STATE/check_heartbeat.log.tmp" "$STATE/check_heartbeat.log" 2>/dev/null \
        || rm -f "$STATE/check_heartbeat.log.tmp" 2>/dev/null
    if [ -f "$STATE/hf_ob.err" ]; then
        tail -n 200 "$STATE/hf_ob.err" > "$STATE/hf_ob.err.tmp" 2>/dev/null \
            && mv "$STATE/hf_ob.err.tmp" "$STATE/hf_ob.err" 2>/dev/null \
            || rm -f "$STATE/hf_ob.err.tmp" 2>/dev/null
    fi
fi

exit "$EXIT"
