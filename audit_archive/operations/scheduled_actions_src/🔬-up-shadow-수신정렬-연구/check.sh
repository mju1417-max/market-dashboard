#!/bin/sh
# 🔬 UP Shadow 수신정렬 연구 — 5분마다 무과금(AI 호출 0)으로 '수집 완료 직후' 1회 측정.
#
# 무엇을 하는가
#   research/p46_up_shadow_causality_and_models.py --stage live 를 실행한다.
#   ① 라이브 수집기 DB(📈-업비트-모의투자-분석/state/upbit_1m.db)를 mode=ro 로만 읽어
#      bar_receipts 로 종목별 **최신 실수신 봉**을 잡고,
#   ② 그 봉까지만 특징을 계산하고(feature_available_at <= decision_at),
#   ③ 결정 시각 이후 마감되는 첫 봉 종가를 진입가로 기록하며(entry_at > decision_at),
#   ④ 동결 모델(fold_models.pkl)로 규칙·로지스틱·LightGBM 상위 3건(60분 쿨다운)을 남긴다.
#   49차 트랙A P0-1 이후 candles_1m 조회는 종목별 PK(market, ts_utc) 범위 조회다(값·결정규칙 동일).
#
# 원장 위치
#   체크 샌드박스는 자기 state/ 밖이 읽기전용이므로 결과는 state/live_signals.jsonl 에 쌓고,
#   AI 턴(또는 트랙A 배치)에서 `--stage ingest --state-dir <이 폴더>/state` 로 연구 DB
#   (research/.p46_shadow/p46_shadow.db)에 멱등 반영한다. state/runs.jsonl 이 회차 인덱스다.
#
# 종료 코드
#   1 = 정상(quiet). 새 수신이 없으면 아무것도 쓰지 않고 조용히 끝난다 — AI를 깨우지 않는다.
#   0 = 06시 다이제스트 직송(텔레그램)이 실패한 회차(하루 1회). 그때만 AI 턴이 열린다.
#   2 = 관측 실패(라이브 DB 읽기 불가·러너 비정상 종료). 사유를 stderr 로 남긴다.
set +e
export LD_LIBRARY_PATH="<WORKSPACE>/.venv_research/lib:${LD_LIBRARY_PATH:-}"
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
STATE="$CHECK_DIR/state"
PY=<WORKSPACE>/.venv_research/bin/python
DB="<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
MOD=<WORKSPACE>/research/p46_up_shadow_causality_and_models.py
mkdir -p "$STATE" 2>/dev/null || true

[ -x "$PY" ] || { echo "research venv python 없음: $PY" >&2; exit 2; }
[ -r "$DB" ] || { echo "라이브 DB 읽기 불가: $DB" >&2; exit 2; }
[ -r "$MOD" ] || { echo "러너 없음: $MOD" >&2; exit 2; }

T0=$(date +%s 2>/dev/null || echo 0)
OUT=$(timeout -k 2 55 "$PY" "$MOD" --stage live --rounds 1 --state-out "$STATE" --quiet 2>"$STATE/runner.err")
RC=$?
T1=$(date +%s 2>/dev/null || echo 0)
if [ $RC -eq 124 ]; then
  STREAK=$(cat "$STATE/timeout_streak" 2>/dev/null || echo 0)
  STREAK=$((STREAK + 1))
  echo "$STREAK" > "$STATE/timeout_streak" 2>/dev/null || true
  echo "$(date '+%Y-%m-%d %H:%M:%S') KST\ttimeout_55s\tstreak=$STREAK" >> "$STATE/check_heartbeat.log"
  if [ "$STREAK" -ge 3 ]; then
    echo "p46_up_shadow 55s 연속 타임아웃 ($STREAK회)" >&2
    exit 2
  fi
  exit 1
fi
if [ $RC -ne 0 ]; then
  echo "$(date '+%Y-%m-%d %H:%M:%S') KST\tfailed rc=$RC\trunner.err 참조" >> "$STATE/check_heartbeat.log"
  tail -n 3 "$STATE/runner.err" >&2
  exit 2
fi
echo 0 > "$STATE/timeout_streak" 2>/dev/null || true

# 새 회차가 있었는지(runner 는 같은 수신 사이클이면 아무것도 쓰지 않는다)
NEW=0
if [ -f "$STATE/last_run.json" ]; then
  NEW=$("$PY" - "$STATE" "$T0" <<'PY'
import json, sys
from pathlib import Path
sd = Path(sys.argv[1]); t0 = int(sys.argv[2])
try:
    lr = json.loads((sd / "last_run.json").read_text(encoding="utf-8"))
    print(1 if int(lr.get("decision_at") or 0) >= t0 - 30 else 0)
except Exception:
    print(0)
PY
)
fi

# 48차 P0-A/P2: 방금 난 경보 시장의 **결정시점 호가**를 즉시 남긴다(연구 전용, 실패해도 무영향)
#   · 60초 체크 예산을 지키려고 러너가 40초 넘게 걸린 회차는 건너뛴다.
#   · 네트워크가 막혀도 exit 0 이고, 사유는 state/p48_quote_err.log 에만 남는다.
if [ "$NEW" = "1" ] && [ $((T1-T0)) -lt 40 ] && [ -r <WORKSPACE>/research/p48_alert_tracker_and_v16.py ]; then
  "$PY" <WORKSPACE>/research/p48_alert_tracker_and_v16.py --stage quote --state-out "$STATE" \
    --budget-s 4 --quiet >/dev/null 2>>"$STATE/runner.err" || true
fi

# ── 판단 시점 후보·특징·수신시각 자동 저장 (DDEV-20261127-01, 2026-11-27)
#    왜: 과거 후보는 봉으로 다시 만들 수 있어도 '그때 실제로 도착한 시각(bar_receipts)'은 저장하지
#        않으면 전진 표본으로 복원되지 않는다. 사후 구성 표본(.p92_rank)과 분리 집계한다.
#    안전: 러너가 40초를 넘긴 회차는 건너뛰고, 하드 타임아웃 6초, 실패해도 이 회차의 종료코드는 그대로다.
#        쓰기는 이 액션 state/ 안(daily_dev_snapshot.db)에만 한다. LIVE DB 는 mode=ro 로만 읽는다.
SNAP="snap=-"
if [ $((T1-T0)) -lt 40 ] && [ -r <WORKSPACE>/research/daily_dev_snapshot.py ]; then
  timeout 6 "$PY" <WORKSPACE>/research/daily_dev_snapshot.py --state-out "$STATE" \
    --quiet >>"$STATE/runner.err" 2>&1
  # 성숙(진입 후 120분)한 전진 후보의 실현 최대 상승폭·오차 기록(판단 시점 값은 건드리지 않는다)
  timeout 6 "$PY" <WORKSPACE>/research/daily_dev_snapshot.py --state-out "$STATE" --settle --quiet \
    >>"$STATE/runner.err" 2>&1
  if [ -f "$STATE/daily_dev_snapshot_last.json" ]; then
    SNAP=$("$PY" - "$STATE/daily_dev_snapshot_last.json" <<'PYSNAP' 2>/dev/null || echo "snap=err"
import json, sys
try:
    d = json.load(open(sys.argv[1], encoding="utf-8"))
    print("snap=%s elig=%s near=%s %ss" % (d.get("n_cand"), d.get("n_elig"), d.get("n_near"), d.get("sec")))
except Exception:
    print("snap=err")
PYSNAP
)
  fi
fi
if [ -z "$SNAP" ]; then SNAP="snap=err"; fi

echo "$(date '+%Y-%m-%d %H:%M:%S') KST\t$( [ "$NEW" = "1" ] && echo measured || echo quiet )\t$((T1-T0))s\t$SNAP" >> "$STATE/check_heartbeat.log"

# ── 06시 다이제스트 (49차 트랙A P0-2)
#    collect → prune → backfill → track → quotes-paired → report 를 **state 안에서** 무과금으로 돌린다.
#    · 체크 샌드박스는 state/ 밖이 읽기전용이므로 체인 산출물 DB·요약·피드·잠금은 전부 state/p49_digest/.
#    · 단계별 체크포인트: 시간예산이 모자라면 남은 단계를 다음 회차로 넘긴다(완료 단계 재실행 없음).
#    · API 는 결측 분만·종목당 1회·회차 상한 40·하루 상한 400, 5분 러너가 오래 걸린 회차는 건드리지 않는다.
#    · AI 호출 0: 체인이 끝난 회차에서만 (예전과 같은) 하루 1회 다이제스트 턴이 열린다. 미완료면 exit 1(quiet).
P49=<WORKSPACE>/research/p49_pk_and_digest_verify.py
DIGEST=0
if [ -r "$P49" ] && [ $(( $(date +%s 2>/dev/null || echo "$T1") - T0 )) -lt 44 ]; then
  DIGEST=$("$PY" - "$STATE" <<'PY'
import json, sys, datetime as dt
from pathlib import Path
sd = Path(sys.argv[1])
if (sd / ".digest_force").exists():   # 검증용 스위치(state/.digest_force + .digest_dry)
    print(1); raise SystemExit
now = dt.datetime.now(dt.timezone(dt.timedelta(hours=9)))
today = now.strftime("%Y-%m-%d")
if now.hour != 6:                      # 06:00~06:59 KST 창
    print(0); raise SystemExit
try:
    dg = json.loads((sd / "last_digest.json").read_text(encoding="utf-8"))
except Exception:
    dg = {}
if dg.get("date") == today:            # 오늘 다이제스트는 이미 닫혔다
    print(0); raise SystemExit
try:
    ck = json.loads((sd / "p49_digest" / "ckpt.json").read_text(encoding="utf-8"))
except Exception:
    ck = {}
started = ck.get("date") == today and any((v or {}).get("done")
                                          for v in (ck.get("stages") or {}).values())
n = 0
try:
    n = sum(1 for _ in open(sd / "live_signals.jsonl", encoding="utf-8"))
except Exception:
    n = 0
if not started and n <= 0:             # 06시 턴이 원장을 archive 로 옮긴 뒤여도 최근 2개는 본다
    try:
        n = sum(len(p.read_text(encoding="utf-8").splitlines())
                for p in sorted((sd / "archive").glob("*-live_signals.jsonl"))[-2:])
    except Exception:
        n = 0
print(1 if (started or n > 0) else 0)
PY
)
fi

if [ "$DIGEST" = "1" ]; then
  mkdir -p "$STATE/p49_digest" 2>/dev/null || true
  T2=$(date +%s 2>/dev/null || echo 0)
  BUDGET=$((48 - (T2 - T0)))
  [ "$BUDGET" -gt 35 ] && BUDGET=35
  if [ "$BUDGET" -lt 6 ]; then
    echo "$(date '+%Y-%m-%d %H:%M:%S') KST\tdigest skipped elapsed=$((T2-T0))s" >> "$STATE/p49_digest/chain.log"
    exit 1
  fi
  MIN=$("$PY" - <<'PY'
import datetime as dt
print(dt.datetime.now(dt.timezone(dt.timedelta(hours=9))).minute)
PY
)
  FINAL=""
  [ "$MIN" -ge 45 ] && FINAL="--final"
  HARD_TO=$((BUDGET + 3))
  timeout -k 2 "$HARD_TO" "$PY" "$P49" --stage digest --state-dir "$STATE" --budget-s "$BUDGET" --quiet $FINAL \
      >> "$STATE/p49_digest/last_out.txt" 2>&1
  RC=$?
  T3=$(date +%s 2>/dev/null || echo 0)
  echo "$(date '+%Y-%m-%d %H:%M:%S') KST\tdigest rc=$RC budget=${BUDGET}s took=$((T3-T2))s final=${FINAL:-no}" \
    >> "$STATE/p49_digest/chain.log"
  if [ $RC -eq 0 ] || [ -n "$FINAL" ]; then
    "$PY" - "$STATE" <<'PY'
import json, sys, datetime as dt
from pathlib import Path
sd = Path(sys.argv[1]); dd = sd / "p49_digest"
today = dt.datetime.now(dt.timezone(dt.timedelta(hours=9))).strftime("%Y-%m-%d")
dg = {}
try:
    dg = json.loads((dd / ("summary_%s.json" % today)).read_text(encoding="utf-8"))
except Exception:
    dg = {}
st = {}
try:
    st = json.loads((dd / "status.json").read_text(encoding="utf-8"))
except Exception:
    st = {}
stg = " ".join("%s=%ss%s" % (k, v.get("seconds"), "" if v.get("ok") else "(fail)")
               for k, v in (dg.get("stages") or {}).items())
c = dg.get("counts") or {}
print("digest_due date=%s complete=%s partial=%s state=%s"
      % (dg.get("date") or today, int(bool(dg.get("digest_complete"))),
         int(bool(dg.get("partial"))), sd))
print("chain stages=%s next_stage=%s reason=%s errors=%d"
      % (stg or "none", dg.get("next_stage") or st.get("next_stage"),
         dg.get("reason") or st.get("reason"), len(dg.get("stage_errors") or [])))
if c:
    print("alerts=%s tracking=%s by_source=%s" % (c.get("alerts"), c.get("tracking"), c.get("by_source")))
print("matured=%s priced_carry10=%s net_mean_pct=%s live_alerts=%s"
      % (dg.get("matured"), dg.get("priced_rate_carry10"), dg.get("net_mean_pct"), dg.get("live_alerts")))
print("digest_md=%s digest_json=%s db=%s"
      % (dg.get("daily_md"), dg.get("daily_json"), dd / "p48_digest.db"))
print("ingest=research/p46_up_shadow_causality_and_models.py --stage ingest --state-dir %s" % sd)
PY
    # ── 다이제스트를 AI 없이 텔레그램으로 직송하고 last_digest 를 닫는다(0원, 2026-11-23 승인 #13892).
    #    · 지난 24시간 측정 사실 + 누적 지연 통계를 한 메시지로 보낸다.
    #    · 연구 DB 적재(p46 ingest/alignment)는 체크 샌드박스가 research/ 쓰기를 막아 보류된다
    #      (원본 state/live_signals.jsonl 은 그대로 남아 쓰기가 되는 AI 회차가 반영한다).
    #    · 발송에 실패했을 때만 exit 0 으로 AI 폴백을 연다(하루 1회까지만).
    CLOSER=<WORKSPACE>/research/up_shadow_digest_close.py
    CLOSE_ARGS=""
    if [ -f "$STATE/.digest_dry" ]; then CLOSE_ARGS="--dry-run"; fi
    T4=$(date +%s 2>/dev/null || echo 0)
    REM=$(( 56 - (T4 - ${T0:-$T4}) ))
    if [ -r "$CLOSER" ] && [ "$REM" -ge 8 ]; then
      CLOSE_BUDGET=12
      [ "$REM" -lt 15 ] && CLOSE_BUDGET=$(( REM - 3 ))
      "$PY" "$CLOSER" --state-dir "$STATE" --budget-s "$CLOSE_BUDGET" $CLOSE_ARGS \
          >> "$STATE/p49_digest/close.log" 2>&1
      CLOSE_RC=$?
      echo "$(date '+%Y-%m-%d %H:%M:%S') KST\tclose rc=$CLOSE_RC budget=${CLOSE_BUDGET}s rem=${REM}s args=${CLOSE_ARGS:-none}" \
        >> "$STATE/p49_digest/chain.log"
      if [ $CLOSE_RC -eq 0 ]; then
        exit 1
      fi
    else
      # 60초 예산이 모자라면 이번 회차엔 닫지 않고 다음 5분 회차가 이어받는다(06시 창 안).
      echo "$(date '+%Y-%m-%d %H:%M:%S') KST\tclose skipped rem=${REM}s" \
        >> "$STATE/p49_digest/chain.log"
      exit 1
    fi
    WAKE=$("$PY" - "$STATE" <<'PY'
import json, sys, datetime as dt
from pathlib import Path
sd = Path(sys.argv[1])
p = sd / "digest_fallback.json"
today = dt.datetime.now(dt.timezone(dt.timedelta(hours=9))).strftime("%Y-%m-%d")
try:
    d = json.loads(p.read_text(encoding="utf-8"))
except Exception:
    d = {}
if d.get("date") != today:
    d = {"date": today, "attempts": 0}
d["attempts"] = int(d.get("attempts") or 0) + 1
try:
    p.write_text(json.dumps(d, ensure_ascii=False), encoding="utf-8")
except Exception:
    pass
print(1 if d["attempts"] <= 1 else 0)
PY
)
    if [ "$WAKE" = "1" ]; then exit 0; fi
    echo "다이제스트 직송 실패(rc=$CLOSE_RC) — 오늘 AI 폴백은 이미 열렸으니 조용히 넘깁니다" >&2
    exit 1
  fi
  exit 1
fi

exit 1
