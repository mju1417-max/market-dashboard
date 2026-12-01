#!/bin/sh
# 🔬 자가발전 패턴 연구 — 30분마다 무과금(AI 호출 0)으로 증분 연구 1회차를 돌린다.
#
# 무엇을 하는가
#   research/generation_rotation.py 를 --budget 32 로 실행한다(그 안에서 auto_researcher 엔진 1회 +
#   세대교체 7단계: 이전 세대 보존 · 신규 범위 · 버전/해시 · 후보 평가 · 통과/실패 저장 ·
#   Shadow 등록 · 실패 원장 연결). 신규 데이터가 없으면 no_new_data 로 정상 대기한다.
#   ① 운영 1분봉 DB(수집 액션 state/upbit_1m.db)를 mode=ro 로만 읽어
#      제크포인트 이후 **신규 봉만** research_panel 에 적재(급등 표본 + 비급등 대조군),
#   ② 라벨(전방 60분)이 확정된 봉만 처리하므로 미래 누출이 없다,
#   ③ 적재가 끝난 회차에 한해 고정 격자(2~3조건 272개)를 온라인 FIFO/쿨다운으로
#      기준선(ACCEL·ZVOL2.5)과 공정 비교하고, 모든 후보·실패 사유를 knowledge.db 에 남긴다.
#   ④ 45초 셸 상한 안에서 안전 중단되면 ingest_checkpoint 에서 다음 회차가 이어서 재개한다.
#
# 원장 위치(중요)
#   예약 실행(check 샌드박스)은 자기 state/ 밖이 읽기전용이므로, 이 액션의 원장은 항상
#   **state/knowledge.db** 로 고정한다(운영 실측: research/ 쓰기 불가). 경로를 상황에 따라
#   바꾸면 체크포인트·홀드아웃 장부가 다른 DB 로 갈라져 같은 OOS 를 다시 보게 될 수 있다.
#   research/ 가 쓰기 가능한지 여부는 진단용으로만 heartbeat 에 남긴다(research=rw|ro).
#   AI 턴에서 연구 원장(research/knowledge.db)을 직접 다룰 때는 --db 를 명시해 실행한다.
#
# 종료: 항상 exit 1(quiet) — 어떤 경우에도 AI를 깨우지 않는다. 이상은 heartbeat 줄에 상태로 남긴다.
#   상태 예: ok · timeout · rc=2(예산중단·다음 회차 재개) · rc=1(오류)

CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
WS=$(cd "$CHECK_DIR/../.." && pwd)
STATE="$CHECK_DIR/state"
T0=$(date +%s 2>/dev/null || echo 0)
mkdir -p "$STATE" 2>/dev/null || true

# ── ① 원장은 이 액션의 state/ 에 고정. research/ 쓰기 가능 여부는 진단용.
LEDGER="$STATE/knowledge.db"
R_ACCESS="ro"
PROBE="$WS/research/.ar_probe_$$"
if (: > "$PROBE") 2>/dev/null; then
    rm -f "$PROBE" 2>/dev/null
    R_ACCESS="rw"
fi
printf '%s\n' "$LEDGER" > "$STATE/ledger_path.txt" 2>/dev/null || true

# ── ③ (41차 P0-A) 회차 출처(run_origin) 판별 — 정규 예약 / 수동 테스트 / AI 수동을 구분해 기록한다.
#   1순위 환경변수 ROT_RUN_ORIGIN(테스트·재현용), 2순위 state/force_origin 파일,
#   3순위 예약 시각 정렬(meta.json next_run_at ±180초 → scheduled, 그 밖은 test).
ORIGIN=""
OEVID=""
if [ -n "${ROT_RUN_ORIGIN:-}" ]; then
    case "$ROT_RUN_ORIGIN" in
        scheduled|test|manual|unknown) ORIGIN="$ROT_RUN_ORIGIN" ;;
        *) ORIGIN="unknown" ;;
    esac
    OEVID="env:ROT_RUN_ORIGIN"
elif [ -f "$STATE/force_origin" ]; then
    ORIGIN=$(head -n1 "$STATE/force_origin" 2>/dev/null | tr -d ' \r\n')
    case "$ORIGIN" in
        scheduled|test|manual) OEVID="force_file" ;;
        *) ORIGIN="unknown"; OEVID="force_file_invalid" ;;
    esac
else
    ORIGIN=$(python3 - "$CHECK_DIR/meta.json" <<'PYORIGIN' 2>/dev/null
import json, sys, datetime as dt
try:
    m = json.loads(open(sys.argv[1], encoding="utf-8").read())
    t = dt.datetime.fromisoformat(str(m.get("next_run_at")).replace("Z", "+00:00"))
    delta = abs((dt.datetime.now(dt.timezone.utc) - t).total_seconds())
    print("scheduled" if delta <= 180 else "test")
except Exception:
    print("unknown")
PYORIGIN
)
    case "$ORIGIN" in
        scheduled) OEVID="slot_within_180s" ;;
        test) OEVID="off_slot" ;;
        *) ORIGIN="unknown"; OEVID="meta_unreadable" ;;
    esac
fi
export ROT_RUN_ORIGIN="$ORIGIN"

# ── ② 증분 연구 1회차 + 세대교체 7단계 연결(45초 셸 상한, 내부 32초 예산)
#    generation_rotation 이 auto_researcher(평가 엔진)를 호출한 뒤
#    ①이전 세대 보존 ②신규 범위 ③버전·해시 ④후보 평가 ⑤통과·실패 저장 ⑥Shadow 등록 ⑦실패 원장 연결
#    을 자동으로 이어 붙인다. 신규 데이터가 없으면 no_new_data 로 정상 대기한다.
#    P0-3: 다른 5분 파이프라인이 막 끝난 직후에 겹쳐 시작하지 않도록 0~4초 지연을 둔다
#    (수집 액션 회차는 46~49초씩 돌아 :x4~:x9 사이에 끝난다). 회차 예산은 그대로 32초.
_sec=$(date +%S 2>/dev/null || echo 0)
_sec=${_sec#0}
sleep "$(( ${_sec:-0} % 3 ))" 2>/dev/null || true

# ── PATCH(evo-20261124-track1 #10): **평가 전용 회차** 판별 ---------------------------
#   문제(실측 2026-11-24): 이 액션은 11-23 02:08 이후 30시간 동안 `tested=0`이었다.
#     · 엔진 고정비용(워터마크 6.3s + DEV 지문 8.0s + 롤 4.5s + 적재 4.5s ≈ 20s)이 엔진 예산 16s를 넘고
#     · 272 격자 평가 자체가 21~26s(격리 재현: 34s 예산에서 28.1s에 272/272 완료)
#     · 예산이 모자란 회차는 격자 루프에 **들어가기 전에** 끝나 candidate_trials가 0행 → 다음 회차도 처음부터.
#   수리: 직전 회차가 budget_stop(평가 미완)이면 이번 회차를 **평가 우선**으로 돌린다
#     — 앞단 운영 연결은 건너뛰고(그 단계는 다음 회차), 회전에 34s/46s를 준다. 셸 timeout 50.
EVAL_ROUND=$(python3 - "$STATE" <<'PYEVAL' 2>/dev/null || echo 0
import json, sys
from pathlib import Path
st = Path(sys.argv[1])
def load(n):
    try:
        d = json.loads((st / n).read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}
rot = load(".rot_last.json")
eng = rot.get("engine") or {}
ck = (load("rotation_checkpoint.json").get("markets") or {}).get("UP") or {}
pending = (rot.get("status") == "budget_stop" and not eng.get("tested")
           and (eng.get("run_key") or ck.get("run_key")))
print(1 if (pending or (ck.get("deferred_steps") or [])) else 0)
PYEVAL
)
ROT_BUDGET=16; ROT_TOTAL=24; ROT_TIMEOUT=26; PROD_TIMEOUT=28; PROD_BUDGET=16
if [ "$EVAL_ROUND" = "1" ]; then
    ROT_BUDGET=34; ROT_TOTAL=46; ROT_TIMEOUT=50; PROD_TIMEOUT=6; PROD_BUDGET=4
fi

# ── ②-0 (30차 P1-E) 운영 연결 자기발전: KR·US 세대교체 + 진짜 미래 Shadow 한 단계.
#   30분 회차마다 UP→KR→US 순환으로 **한 시장 한 단계**만 돌린다(내부 예산 11초·하드 타임아웃 14초).
#   rotate 는 세대교체(적재·272 격자·동결·Shadow 등록), shadow_* 는 등록 이후 실제 봉에서
#   신호·라벨을 수집한다. 60초 셸 상한을 넘기지 않도록 UP 회차 예산을 28초로 줄였다.
PROD_OUT=$(timeout "$PROD_TIMEOUT" python3 "$WS/research/production_connected.py" --stage next \
    --db "$LEDGER" --budget "$PROD_BUDGET" --quiet 2>>"$STATE/auto_researcher_err.log")
PROD_RC=$?
PROD_LINE=$(printf '%s' "$PROD_OUT" | python3 -c '
import sys, json
raw = sys.stdin.read().strip()
try:
    d = json.loads(raw.splitlines()[-1]) if raw else {}
except Exception:
    d = {}
d = d or {}
x = d.get("detail") or {}
print("prod=%s/%s/%s sig=%s exp=%s settled=%s gen=%s" % (
    d.get("market"), d.get("stage"), d.get("status"),
    x.get("signals_added", x.get("registered", 0)), x.get("expired", 0),
    x.get("settled", 0), x.get("new_gen")))
' 2>/dev/null)
if [ -z "$PROD_LINE" ]; then PROD_LINE="prod=no-json"; fi

OUT=$(timeout "$ROT_TIMEOUT" python3 "$WS/research/generation_rotation.py" --market upbit --budget "$ROT_BUDGET" \
        --total-budget "$ROT_TOTAL" --state-dir "$STATE" \
        --run-origin "$ORIGIN" --origin-evidence "$OEVID" \
        --db "$LEDGER" --quiet 2>>"$STATE/auto_researcher_err.log")
RC=$?

# ── ③ 요약 1줄 추출(파이썬 JSON → 상태 문자열) — 40차: checkpoint_status·미완료 단계를 함께 남긴다
LINE=$(printf '%s' "$OUT" | python3 -c '
import sys, json
raw = sys.stdin.read().strip()
try:
    d = json.loads(raw.splitlines()[-1]) if raw else {}
except Exception:
    d = {}
if not isinstance(d, dict) or not d:
    print("no-json")
else:
    e = d.get("engine") or d
    dfr = d.get("deferred_steps") or []
    print("status=%s new=%s panel=%s tested=%s passed=%s frozen=%s sec=%s ingest=%s rot=%s gen=%s shadow=%s ckpt=%s def=%s" % (
        e.get("status"), e.get("new_rows"), e.get("panel_total"), e.get("tested"),
        e.get("passed"), len(e.get("frozen") or []), e.get("sec"), e.get("ingest_done"),
        d.get("status"), d.get("new_gen"), (d.get("shadow") or {}).get("registered"),
        d.get("checkpoint_status"), (",".join(str(x) for x in dfr) if dfr else "-")))
' 2>/dev/null)
if [ -z "$LINE" ]; then LINE="no-json"; fi

# ── ③-1 40차 P0-1: 회차 원문(rotation_status.json) — 상태 문자열만으로 정상을 판정하지 않도록
#      단계별 상태·예산·미완료 단계·재개 여부를 파일로 남긴다(다음 회차·검증·보고의 근거).
printf '%s' "$OUT" > "$STATE/.rot_last.json" 2>/dev/null || true
printf '%s' "$PROD_OUT" > "$STATE/.prod_last.json" 2>/dev/null || true
TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' > "$STATE/.rot_last_ts" 2>/dev/null || true
python3 - "$STATE" <<'PY' 2>>"$STATE/auto_researcher_err.log" || true
import json, os, sys
from pathlib import Path
st = Path(sys.argv[1])

def load(name):
    try:
        d = json.loads((st / name).read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}

rot = load(".rot_last.json")
prod = load(".prod_last.json")
try:
    at = (st / ".rot_last_ts").read_text().strip()
except Exception:
    at = None
ck = None
try:
    ck_all = json.loads((st / "rotation_checkpoint.json").read_text(encoding="utf-8"))
    ck = (ck_all.get("markets") or {}).get("UP")
except Exception:
    ck = None
doc = dict(at=at, market="UP",
           status=rot.get("status"), checkpoint_status=rot.get("checkpoint_status"),
           run_status=rot.get("run_status"), rotation_id=rot.get("rotation_id"),
           deferred_steps=rot.get("deferred_steps") or [],
           stages=rot.get("stages") or [], budget=rot.get("budget"),
           engine={k: (rot.get("engine") or {}).get(k)
                   for k in ("status", "new_rows", "panel_total", "tested", "passed", "sec",
                             "sec_ingest", "sec_eval", "ingest_done")},
           error=rot.get("error"), note=rot.get("note"),
           resume=rot.get("resumed"),
           production=dict(market=prod.get("market"), stage=prod.get("stage"),
                           status=prod.get("status"), sec=prod.get("sec"),
                           detail=(prod.get("detail") or {}) if isinstance(prod.get("detail"), dict) else None),
           checkpoint=ck)
tmp = str(st / "rotation_status.json.tmp")
with open(tmp, "w", encoding="utf-8") as f:
    json.dump(doc, f, ensure_ascii=False, default=str, indent=1)
os.replace(tmp, str(st / "rotation_status.json"))
PY

# ── ④ 하트비트 1줄(시각 <TAB> 상태 <TAB> 소요초 <TAB> 원장 <TAB> research접근 <TAB> 요약)
NOW=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$((NOW - T0))
if [ "$ELAPSED" -lt 0 ]; then ELAPSED=0; fi
TS=$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null) || TS="unknown KST"
ST="ok"
if [ "$RC" -eq 124 ]; then ST="timeout"; fi
if [ "$RC" -ne 0 ] && [ "$RC" -ne 124 ]; then ST="rc=$RC"; fi
# P0-3: 일시적 원장 잠금은 '실제 오류'와 구분해 조용히 넘긴다(AI 호출 낭비 방지).
#   실패 원문·sqlite_errorcode 는 원장 rotation_errors 에 남으므로 heartbeat 는 상태만 알린다.
case "$LINE" in
    *"status=busy_skip"*|*"sqlite_errorcode"*) ST="$ST lock-skip" ;;
esac
if [ "$LINE" = "no-json" ]; then ST="$ST no-json"; fi
LOG="$STATE/check_heartbeat.log"
# 매시 00분 회차에 로그를 2,000줄로 줄인다(무한 증가 방지).
if [ "$(TZ=Asia/Seoul date '+%M' 2>/dev/null)" = "00" ]; then
    tail -n 2000 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null || rm -f "$LOG.tmp" 2>/dev/null
    tail -n 2000 "$STATE/auto_researcher_err.log" > "$STATE/auto_researcher_err.log.tmp" 2>/dev/null \
        && mv "$STATE/auto_researcher_err.log.tmp" "$STATE/auto_researcher_err.log" 2>/dev/null || true
fi
printf '%s\t%s\t%ss\t%s\t%s\t%s\t%s\torigin=%s(%s)\n' "$TS" "$ST" "$ELAPSED" "state" "research=$R_ACCESS" "$LINE" "$PROD_LINE" "$ORIGIN" "$OEVID" >> "$LOG" 2>/dev/null || true

# 잠금 경합으로 실패한 회차는 exit 1(quiet) — 다음 30분 회차가 이어받는다.
case "$LINE" in
    *"status=busy_skip"*) exit 1 ;;
esac
exit 1
