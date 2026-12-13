#!/bin/sh
# 🔬 자가발전 패턴 연구 — 30분마다 무과금(AI 호출 0)으로 **새 데이터를 파는** 연구 회차를 돌린다.
#
# 108차 개편(2026-11-29)
#   증상: `tested=0` 이 하루 종일 이어졌다. 원인은 두 가지였다.
#     ① 엔진(auto_researcher)의 게이트가 **DEV 입력 서명**이라, DEV 창이 하루에 한 번만 넓어지는 동안
#        서명이 같아 272 격자를 아예 돌리지 않았다(`eval=same_dev_signature`).
#     ② 하루 한 번 서명이 바뀐 회차는 적재(16초)+격자(21초)가 30~40초 예산을 넘겨 `budget_stop`.
#   개편: 회차마다 **P108 엔진**(research/p108_engine.py)이 표본을 증분 적재하고, 데이터에서 역추출한
#     조건 후보를 1~2 배치씩 실제로 평가한다(0원 파이썬). 세대교체(auto_researcher 272 격자)는
#     회전 유지보수로 낮춰 6회차마다 한 번만 돌린다(고정비용 30초 때문에 매 회차에 넣으면 40초를 넘는다).
#
# 회차 구성
#   · 일반 회차: P108 엔진(--budget 14, shell-budget 20 · timeout 21) → 운영 연결 한 단계(budget 10, timeout 26)
#   · 적재 회차(P122, 이번 시장의 next_stage=rotate): P108 은 **경량 8초**(바이낸스·Shadow 팔·지터 sleep 생략,
#     budget 8 · shell-budget 11 · timeout 12)로 평가 배치를 돌리고 rotate 에 budget 32 · timeout 42 를 준다(2026-12-05 ⑤).
#   · 따라잡기 회차(KR/US 패널 4시간↑ 또는 rotate 정체): P108 을 쉬고 rotate 에 budget 36 · timeout 44(연속 2회까지)
#   · 유지보수 회차(1/6 또는 평가 대기): 세대교체 회전(--budget 26/34, timeout 38). P108 은 쉰다.
#   셸 상한 60초 안에서 일반 46초·적재 54초(경량 P108 12초 포함)·따라잡기 44초·유지보수 38초로 끝난다
#   (2026-12-01 실측 일반 24~40초. P108 은 스스로 마감을 지켜 JSON 을 내고, 셸이 SIGKILL 하는 일은 없다).
#   ※ 2026-12-01 수리: `timeout 18` + 엔진 마감이 import 시간만큼 어긋나 4회 연속 rc=124 였다.
#     엔진이 `--shell-budget`(프로세스 시작 기준)으로 스스로 끝내고, 단계 우선순위를
#     '평가 먼저 → 보강 나중'으로 바꿨다. 자세한 실측은 action.md 참조.
#
# ※ 2026-12-02 수리(적재 정지): 15초 호가 색인이 `where ts >= ?` 전 테이블 스캔(9.7~16.2초)으로
#   회차를 먼저 먹어, 적재가 `t_start+7` 마감에 걸려 `bars.empty`(new=0)로 끝났다(12-01 23:32~12-02 17:26).
#   이제 **엔진이 순서와 예산을 스스로 잡는다** — 적재가 첫 본작업이고, HF 는 적재 뒤 필요한
#   종목·구간만 읽는다(`attach_hf`). 셀 인자(--budget 14 · --shell-budget 20 · timeout 21)는 그대로다.
#   실측 12-02 18:11: 적재 3.46초·new=475·hf_attach 0.99초·tested 48·회차 14.5초(테스트 4검사 PASS).
#
# P123 편입(2026-12-01)
#   일반 회차에만(적재·따라잡기·유지보수 회차는 35~46초를 이미 쓰므로 건너뛴다) 남은 시간으로
#   `research/p123_selfevolve.py` 를 돌린다. 예산 = min(12, 45 - 경과 - 2)초, 하한 4초, 셸 timeout = 예산+3초.
#   ⇒ 최악(경과 27초 + timeout 15)에도 42초로 60초를 넘지 않고, 목표(45초)도 지킨다. 4초 미만이면 아예 건너뛴다.
#   P123 은 상태·원장·캐시를 전부 state/p123/ 아래에만 쓴다(샌드박스 규칙). 3시장 순환 진화 + OOS 승격 게이트.
#
# 원장 위치(중요)
#   이 액션의 원장은 **state/knowledge.db** 로 고정한다(예약 샌드박스는 state/ 밖이 읽기전용).
#   P108 은 자기 원장 state/p108_engine.db 를 따로 쓴다(세대교체 원장과 섞지 않는다).
#   운영 DB(upbit_1m.db, upbit_micro.db)는 **mode=ro** 로만 읽는다.
#
# P108 원장 분할(2026-12-13 정욱님 "p108·knowledge 분할도 착수해 줘")
#   · p108_engine.db 는 최근 21일만 라이브에 두고, 그보다 오래된 행은 `🗄️-3시장-db-자동분할` 이
#     state/p108_archive/ 파트로 **무손실 이동**한다(삭제 없음). 표별 500MiB 미만 유지.
#   · 엔진은 회차 시작에 state/.p108_split.lock 을 보고, 있으면 이번 회차를 건너뛴다(잃는 행 0).
#   · 종전 12일(p108_trials)·7일(p108_candidates/census) **삭제 로직은 폐기**했다.
#
# 종료: 항상 exit 1(quiet) — 어떤 경우에도 AI를 깨우지 않는다. 이상은 heartbeat 줄에 상태로 남긴다.

CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
WS=$(cd "$CHECK_DIR/../.." && pwd)
STATE="$CHECK_DIR/state"
T0=$(date +%s 2>/dev/null || echo 0)
mkdir -p "$STATE" 2>/dev/null || true
LEDGER="$STATE/knowledge.db"
P108_DB="$STATE/p108_engine.db"
R_ACCESS="ro"
PROBE="$WS/research/.ar_probe_$$"
if (: > "$PROBE") 2>/dev/null; then
    rm -f "$PROBE" 2>/dev/null
    R_ACCESS="rw"
fi
# 2026-12-13 knowledge.db 패널 분할: 분할 스크립트가 도는 동안은 회차를 열지 않는다.
#   (분할은 한 스냅숏을 새 파일로 다시 만들어 교체하므로, 그 사이에 들어온 쓰기는 새 파일에 없다)
if [ -f "$STATE/.split_in_progress" ]; then
    _sm=$(python3 - "$STATE/.split_in_progress" <<'PYSPLIT' 2>/dev/null || echo 999999
import json, sys, time
try:
    at = json.load(open(sys.argv[1], encoding="utf-8")).get("at", "")
    t = time.mktime(time.strptime(at, "%Y-%m-%d %H:%M:%S"))
except Exception:
    t = 0
print(int(time.time() - t))
PYSPLIT
)
    if [ "${_sm:-999999}" -lt 1800 ]; then
        printf '%s\t%s\tstate\t분할진행중(%ss)\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S')" "${_sm:-0}" \
            >> "$STATE/check_heartbeat.log" 2>/dev/null || true
        exit 1
    fi
    # 30분 넘은 표식은 크래시 잔재 — 지우고 정상 진행
    rm -f "$STATE/.split_in_progress" 2>/dev/null || true
fi
printf '%s\n' "$LEDGER" > "$STATE/ledger_path.txt" 2>/dev/null || true
# SQLITE_CANTOPEN(14) 재발 방지 — 임시파일을 state/ 안 디스크로 돌린다(기본 TMPDIR 이 작은 tmpfs).
mkdir -p "$STATE/tmp" 2>/dev/null || true
TMPDIR="$STATE/tmp"
export TMPDIR
# 2026-11-30 P122(D2): 적재 청크 240초 → 600초.
#   `ingest_chunk` 의 비용은 데이터 양이 아니라 **청크마다 반복되는 구간 조회**(전 종목 2시간 창, 약 20만행)가
#   지배한다. 실측(같은 30분 구간·운영 원장 사본): 240초 청크 18.1초(10회 조회) → 600초 3.7초(3회) → 1200초 5.24초.
#   즉 600초가 같은 데이터를 4.9배 싸게 넣는다. 커서 단위가 10분으로 굵어지지만 회차마다 최소 1청크가
#   전진하는 성질은 그대로다(상한은 auto_researcher.MAX_BUDGET_SEC). 원복: 이 줄을 지우면 240초.
export AR_INGEST_CHUNK_SEC=600

# ── 회차 출처(run_origin) 판별 — 정규 예약 / 수동 테스트 / AI 수동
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

# ── 회차 종류 결정: 유지보수(세대교체) / 일반(P108 탐색)
DEC=$(python3 - "$STATE" <<'PYDEC' 2>/dev/null || echo 0
import json, sys, time
from pathlib import Path
st = Path(sys.argv[1])
p = st / ".p108_round_no"
try:
    n = int((p.read_text() or "0").strip())
except Exception:
    n = 0
n += 1
try:
    p.write_text(str(n))
except Exception:
    pass
def load(name):
    try:
        d = json.loads((st / name).read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}
rot = load(".rot_last.json")
ck = (load("rotation_checkpoint.json").get("markets") or {}).get("UP") or {}
dfr = (rot.get("deferred_steps") or []) + (ck.get("deferred_steps") or [] if isinstance(ck, dict) else [])
ep = bool(rot.get("eval_pending")) or bool(ck.get("eval_pending") if isinstance(ck, dict) else False) or (4 in dfr)
try:
    last_m = float((st / ".p108_last_maint").read_text().strip() or 0)
except Exception:
    last_m = 0
maint = (n % 6 == 0) or (ep and (time.time() - last_m) > 1500)
if maint:
    try:
        (st / ".p108_last_maint").write_text(str(int(time.time())))
    except Exception:
        pass
print(1 if maint else 0)
PYDEC
)

P108_OUT=""
P108_LINE="p108=-"
BN_LINE="bn=-"
P108_SKIP=0
ROT_SKIP=0
CATCHUP=0
CATCHUP_INFO="-"
ROT_BUDGET=0; ROT_TOTAL=0; ROT_TIMEOUT=0
PROD_BUDGET=10; PROD_TIMEOUT=26
# P108 예산 — 기본(일반 회차)은 종전값, 적재 회차는 경량(P108_LIGHT=1)으로 8초 평가만 한다.
P108_BUDGET=14; P108_SHELL=20; P108_TIMEOUT=21; P108_BATCHES=2; P108_LIGHT=0
#   적재 회차(rotate)는 P108_LIGHT=1 → budget 8 · shell-budget 11 · timeout 12 (2026-12-05 ⑤).

# ── 적재 백로그 판정(읽기 전용, AI 0원) — 2026-11-30 P122 수리
#   `next_stage=rotate` 가 `ingest_partial` 때문에 고정되면 Shadow 스캔·라벨·평가가 멈춘다.
#   KR·US 회전이 정체했거나 패널 적재가 4시간 넘게 밀린 회차는 P108 을 쉬고 운영 연결에 시간을 몰아준다.
#   (기준값은 research/production_connected.py 의 CATCHUP_BACKLOG_SEC·CATCHUP_MARKETS 가 정한다.)
#
#   2026-11-30 P122(D2): KR 패널 커서가 11-27 15:04 에서 70시간 고정됐다. 원인은 ① 일반 회차의
#   rotate 예산이 10초(총 12초)뿐이라 3분 청크(1.5~2.5초)를 몇 개 못 넣고 끝나는 것, ② 그 예산으로는
#   하루에 필요한 130청크(200~300초)의 1/5 만 공급되는 것, ③ 백로그 판정 자체가 UP DB 의
#   `max(ts_utc)` 전수 스캔(21초)에 걸려 6초 timeout 으로 죽어 **따라잡기 회차가 한 번도 열리지
#   않은 것**이었다. 수리: 이번 회차가 실제로 `rotate` 를 돌릴 차례면 P108 을 쉬고 적재에
#   32초 예산을 준다(UP 유지보수 회전과 같은 수준). 다음 단계를 `--backlog` 의 `next_stage` 로 판정한다.
ROTATE_ROUND=0
if [ "$DEC" != "1" ]; then
    CATCHUP_INFO=$(timeout 8 python3 "$WS/research/production_connected.py" --db "$LEDGER" --backlog \
        2>/dev/null | python3 -c '
import sys, json
raw = sys.stdin.read().strip()
try:
    d = json.loads(raw.splitlines()[-1]) if raw else {}
except Exception:
    d = {}
cur = str(d.get("cursor") or "-")
ns = str(((d.get("markets") or {}).get(cur) or {}).get("next_stage") or "-")
wl = [(int((v or {}).get("backlog_sec") or 0), k) for k, v in (d.get("markets") or {}).items()
      if (v or {}).get("catchup_watch")]
mkt = max(wl)[1] if wl and max(wl)[0] >= 3600 else "-"
print("%d %d %s %s %s %s" % (1 if d.get("catchup_needed") else 0, int(d.get("max_backlog_sec") or 0),
                          ",".join(d.get("rotate_stuck_markets") or []) or "-", cur, ns, mkt))
' 2>/dev/null)
    CU_NEED=0; CU_SEC=0; CU_STUCK="-"; CU_CUR="-"; CU_NEXT="-"; CU_MKT="-"
    set -- $CATCHUP_INFO
    [ -n "${1:-}" ] && CU_NEED="$1"
    [ -n "${2:-}" ] && CU_SEC="$2"
    [ -n "${3:-}" ] && CU_STUCK="$3"
    [ -n "${4:-}" ] && CU_CUR="$4"
    [ -n "${5:-}" ] && CU_NEXT="$5"
    [ -n "${6:-}" ] && CU_MKT="$6"
    case "$CU_NEED" in ''|*[!0-9]*) CU_NEED=0 ;; esac
    case "$CU_SEC" in ''|*[!0-9]*) CU_SEC=0 ;; esac
    # 적재 회차 판정 — 이번에 돌 시장의 다음 단계가 `rotate` 면 적재가 주인공이다.
    case "$CU_NEXT" in rotate) ROTATE_ROUND=1 ;; esac
    # 따라잡기는 연속 2회까지만 — 아니라면 P108 탐색이 계속 굻지 않게 한다.
    CU_STREAK=$(cat "$STATE/.catchup_streak" 2>/dev/null || echo 0)
    case "$CU_STREAK" in ''|*[!0-9]*) CU_STREAK=0 ;; esac
    if [ "$CU_NEED" = "1" ] && [ "$CU_STREAK" -lt 2 ]; then
        CATCHUP=1
        echo $((CU_STREAK + 1)) > "$STATE/.catchup_streak" 2>/dev/null || true
    else
        CATCHUP=0
        echo 0 > "$STATE/.catchup_streak" 2>/dev/null || true
    fi
    CATCHUP_INFO="${CU_SEC}s stuck=$CU_STUCK next=$CU_CUR:$CU_NEXT big=$CU_MKT"
fi

if [ "$DEC" = "1" ]; then
    # 유지보수 회차 — 세대교체 회전(적재·272 격자·세대 표). P108 은 쉰다.
    P108_SKIP=1
    ROT_BUDGET=26; ROT_TOTAL=34; ROT_TIMEOUT=38
elif [ "$CATCHUP" = "1" ]; then
    # 따라잡기 회차 — P108 을 쉬고 운영 연결(적재·Shadow 단계)에 36초 예산을 준다.
    P108_SKIP=1
    ROT_SKIP=1
    PROD_BUDGET=36; PROD_TIMEOUT=44
elif [ "$ROTATE_ROUND" = "1" ]; then
    # 적재 회차(P122) — 이번 시장의 다음 단계가 rotate 다. 적재에 32초를 주되,
    #   2026-12-05 ⑤ 조정: P108 을 통째로 쉬지 않고 **경량 8초 예산**으로 평가 배치를 돌린다.
    #   (24시간 94회차 중 P108 실행 39회·평가 1건 이상 4회였고 rotate skip 이 20회였다.)
    #   실측 12-05: budget 4 → `tested=0`(2.9초, import+적재로 종료) · budget 6~10 → 탑재 상태에 따라
    #   tested 16~32(6.6~10.8초) 혹은 0(임포트가 길면 `ingest_only`) · 격리 콜드 측정은 budget 8에서 tested 32.
    #   그래서 8초 + shell-budget 11을 준다. 지터 sleep·바이낸스·Shadow 팔은 이 회차에서 생략한다.
    #   rotate 예산 32 → generation_rotation 총예산 34 · 엔진 예산 ≈ 27초(UP 유지보수와 같은 수준).
    P108_LIGHT=1
    P108_BUDGET=8; P108_SHELL=11; P108_TIMEOUT=12; P108_BATCHES=1
    ROT_SKIP=1
    PROD_BUDGET=32; PROD_TIMEOUT=42
else
    # 일반 회차 — P108 자가발전 탐색이 주인공. 회전은 건너뛴다.
    ROT_SKIP=1
    ROT_BUDGET=0; ROT_TOTAL=0; ROT_TIMEOUT=0
    # 운영 연결 rotate 는 '새 데이터 없음'이어도 고정비용(보존·서명)이 커서 실측 14~18초가 걸린다.
    #   종전 8초 timeout 은 완주 불가였다(SIGKILL → stdout 0 = 정지의 직접 원인). 26초로 둔다.
    PROD_BUDGET=10; PROD_TIMEOUT=26
fi

# ── ① P108 자가발전 엔진 (0원 파이썬) — 표본 증분 적재 + 데이터 역추출 후보 1~2배치 평가
#   2026-12-05 ⑤ 조정: 적재 회차(rotate)도 P108 을 완전히 쉬지 않고 **경량 8초**(P108_LIGHT=1)로 돌린다.
#     그 회차는 지터 sleep·바이낸스 선행 수집(최대 4초)·Shadow 팔(6초)을 생략하고 셸 예산 11초·timeout 12초로 돈다.
#     일반 회차는 종전 그대로(--budget 14 · shell-budget 20 · timeout 21)다.
#     (실측 12-05: budget 4→tested 0 · 6~10→16~32 또는 0 · 격리 콜드 8→32. 임포트 시간이 결과를 가른다.)
if [ "$P108_SKIP" = "1" ]; then
    if [ "$CATCHUP" = "1" ]; then
        P108_LINE="p108=skipped(catchup)"
    else
        P108_LINE="p108=skipped(maint)"
    fi
else
    _sec=$(date +%S 2>/dev/null || echo 0)
    _sec=${_sec#0}
    if [ "$P108_LIGHT" = "1" ]; then
        # 경량 회차는 지터 sleep(0~2초)·바이낸스 1분봉 수집(최대 4초)을 생략한다 — rotate 적재 몫을 지키기 위해서다.
        BN_LINE="bn=skip(light)"
    else
        sleep "$(( ${_sec:-0} % 3 ))" 2>/dev/null || true
        # ①-0 외부 선행 재료(바이낸스 1분봉) — 회차마다 20종목씩 순환 수집(실패해도 조용히 계속)
        #   2026-12-01 수리: 예산 4초·셸 6초에서는 마지막 커밋/집계가 끝나기 전에 잘려 stdout 이 비었고
        #   (`bn=cut`), 회차마다 6초를 그냥 버렸다. 내부 워치독(SIGALRM)이 예산+1.2초에 JSON 을
        #   반드시 내고, 셸 timeout 은 4초. 실측 2~3초·JSON 보장(단, 예약 샌드박스에서는 바깥 네트워크가
        #   막혀 DNS 에서 멈추면 4초에 잘리고 `bn=cut` 으로 남는다 — 엔진은 기존 바이낸스 봉을 그대로 읽는다).
        BN_OUT=$(timeout 4 python3 "$WS/research/p108_binance_feed.py" --state "$STATE" \
            --budget 1.2 --symbols 20 --quiet 2>>"$STATE/p108_err.log")
        BN_LINE=$(printf '%s' "$BN_OUT" | python3 -c '
import sys, json
raw = sys.stdin.read().strip()
try:
    d = json.loads(raw.splitlines()[-1]) if raw else {}
except Exception:
    d = {}
d = d or {}
print("bn=%s/%s%s" % (d.get("markets"), d.get("rows_total"), ("!" + str(d.get("error"))[:40] if d.get("error") else "")))
' 2>/dev/null)
        if [ -z "$BN_LINE" ]; then BN_LINE="bn=cut"; fi
    fi
    P108_OUT=$(timeout -s ABRT -k 3 "$P108_TIMEOUT" python3 "$WS/research/p108_engine.py" --state "$STATE" \
        --ledger "$LEDGER" --budget "$P108_BUDGET" --batch 16 --batches "$P108_BATCHES" --quiet \
        --shell-budget "$P108_SHELL" \
        2>>"$STATE/p108_err.log")
    P108_RC=$?
    if [ -z "$P108_OUT" ]; then
        P108_LINE="p108=no-json(rc=$P108_RC)"
    else
        P108_LINE=$(printf '%s' "$P108_OUT" | python3 -c '
import sys, json
raw = sys.stdin.read().strip()
try:
    d = json.loads(raw.splitlines()[-1]) if raw else {}
except Exception:
    d = {}
d = d or {}
print("p108=st=%s tested=%s(new=%s,ref=%s) pass=%s watch=%s w=%s rows=%s ev=%s ing=%s hf%%=%s cost%%=%s stag=%s sec=%s" % (
    d.get("status"), d.get("tested"), d.get("new"), d.get("ref"), d.get("pass_"),
    d.get("watch"), d.get("win"), d.get("rows"), d.get("ev"), d.get("ingest"),
    ("%.0f" % (100.0 * d["hf"] / d["ingest"])) if d.get("ingest") and d.get("hf") is not None else "-",
    ("%.0f" % (100.0 * d["meas"] / d["ingest"])) if d.get("ingest") and d.get("meas") is not None else "-",
    d.get("stag") or "-", d.get("sec")))
' 2>/dev/null)
        if [ -z "$P108_LINE" ]; then P108_LINE="p108=parse-error(rc=$P108_RC)"; fi
    fi
    [ "$P108_LIGHT" = "1" ] && P108_LINE="$P108_LINE light8s"
    printf '%s' "$P108_OUT" > "$STATE/.p108_last.json" 2>/dev/null || true
    if [ "$P108_LIGHT" = "1" ]; then
        P108_LINE="$P108_LINE sa=skip(light)"
    else
        # ①-b P108 동결 5공식(A~E) 비거래 Shadow — **새 예약 슬롯 없이** 같은 회차 안에서 관측만 기록한다.
        #   실주문·추천·예산집행 경로 없음(live_enabled=false). 실패해도 P108 회차를 죽이지 않는다.
        _n_sa=$(date +%s 2>/dev/null || echo 0)
        _el_sa=$((_n_sa - T0))
        [ "$_el_sa" -lt 0 ] && _el_sa=0
        _rem_sa=$((50 - _el_sa))
        if [ "$_rem_sa" -ge 18 ]; then
            SA_OUT=$(timeout 5 python3 "$WS/research/p108_shadow_arms.py" --state "$STATE" --budget 4 --quiet \
                2>>"$STATE/p108_err.log")
            SA_LINE=$(printf '%s' "$SA_OUT" | python3 -c '
import sys, json
raw = sys.stdin.read().strip()
try:
    d = json.loads(raw.splitlines()[-1]) if raw else {}
except Exception:
    d = {}
d = d or {}
print("sa=%s/f%s" % (d.get("status", "-"), d.get("fwd", "-")))
' 2>/dev/null)
            if [ -n "$SA_LINE" ]; then P108_LINE="$P108_LINE $SA_LINE"; fi
        else
            P108_LINE="$P108_LINE sa=skip(el=${_el_sa}s)"
        fi
    fi
fi

# ── ② 운영 연결 자기발전: KR·US 세대교체 + 진짜 미래 Shadow 한 단계(UP→KR→US 순환, 1시장)
#   셸 timeout > 내부 예산+2초 여유가 되게 둔다(작으면 rotate 가 중간에 SIGKILL 되어 JSON 이 사라진다).
#   P122: 따라잡기 회차는 커서 시장이 아니라 **백로그가 가장 큰 시장**을 직결로 돌린다.
#   (커서가 US 인 15분 동안 KR 적재는 아무 진전도 없었다 — 그동안 시장은 계속 러를 끼고 있었다.)
#   60초 벽시계 상한 가드: 잔여 시간(50 - 경과)에 맞춰 PROD_TIMEOUT·PROD_BUDGET 을 상한 제한한다.
PROD_TRACE_ENV=""
if [ "$ROT_SKIP" = "1" ]; then
    _n_prod=$(date +%s 2>/dev/null || echo 0)
    _el_prod=$((_n_prod - T0))
    [ "$_el_prod" -lt 0 ] && _el_prod=0
    _rem_prod=$((50 - _el_prod))
    if [ "$_rem_prod" -lt 6 ]; then
        PROD_OUT=""
    else
        if [ "$PROD_TIMEOUT" -gt "$_rem_prod" ]; then
            PROD_TIMEOUT="$_rem_prod"
        fi
        _max_pb=$((_rem_prod - 8))
        [ "$_max_pb" -lt 2 ] && _max_pb=2
        if [ "$PROD_BUDGET" -gt "$_max_pb" ]; then
            PROD_BUDGET="$_max_pb"
        fi
        case "$CATCHUP" in
            1) case "$CU_MKT" in
                   KR|US) PROD_ARGS="--stage rotate --market $CU_MKT" ;;
                   # UP 만 추적 해제(2026-12-04 B 배포). KR/US 는 기본값(추적 유지) 그대로 — 시장이
                   # 확정된 경우에만 env 를 붙인다. `--stage next` 는 시장이 check.sh 밖에서 정해지므로 붙이지 않는다.
                   UP) PROD_ARGS="--stage rotate --market UP"; PROD_TRACE_ENV="AR_TRACE_ALLOC=0" ;;
                   *) PROD_ARGS="--stage next" ;;
               esac ;;
            *) PROD_ARGS="--stage next" ;;
        esac
        PROD_OUT=$(env $PROD_TRACE_ENV timeout "$PROD_TIMEOUT" python3 "$WS/research/production_connected.py" $PROD_ARGS \
            --db "$LEDGER" --budget "$PROD_BUDGET" --quiet 2>>"$STATE/auto_researcher_err.log")
        printf '%s' "$PROD_OUT" > "$STATE/.prod_last.json" 2>/dev/null || true
    fi
fi

# ── ③ 유지보수 회차: 세대교체 회전(auto_researcher 272 격자 + 원장 단계)
#   2026-12-04 B 배포: 이 회차는 **UP 전용**(--market upbit)이므로 여기서만 `AR_TRACE_ALLOC=0` 을 넘긴다.
#     근거·실측: research/ingest_budget_eval/INGEST_B_DEPLOY_20261204.md
#     되돌리기 ① 이 줄의 `AR_TRACE_ALLOC=0 ` 접두만 지우면 추적 복귀(코드 기본값 1).
#     되돌리기 ② 코드 자체 원복: `research/.bak_auto_researcher_pre_b_20261204.py` → `research/auto_researcher.py`.
#     KR/US 는 이 env 를 받지 않는다(파일 기본값 AR_TRACE_ALLOC=1 = 추적 유지).
if [ "$ROT_SKIP" = "1" ]; then
    OUT=""
    RC=0
    ROT_NOTE="rot=skipped(p108-round)"
    : > "$STATE/.rot_skipped_ts" 2>/dev/null || true
else
    _n_rot=$(date +%s 2>/dev/null || echo 0)
    _el_rot=$((_n_rot - T0))
    [ "$_el_rot" -lt 0 ] && _el_rot=0
    _rem_rot=$((50 - _el_rot))
    if [ "$_rem_rot" -lt 8 ]; then
        OUT=""
        RC=0
        ROT_NOTE="rot=skip(el=${_el_rot}s)"
    else
        [ "$ROT_TIMEOUT" -gt "$_rem_rot" ] && ROT_TIMEOUT="$_rem_rot"
        _max_rt=$((_rem_rot - 4)); [ "$_max_rt" -lt 4 ] && _max_rt=4
        [ "$ROT_TOTAL" -gt "$_max_rt" ] && ROT_TOTAL="$_max_rt"
        _max_rb=$((_rem_rot - 8)); [ "$_max_rb" -lt 3 ] && _max_rb=3
        [ "$ROT_BUDGET" -gt "$_max_rb" ] && ROT_BUDGET="$_max_rb"
        OUT=$(AR_TRACE_ALLOC=0 timeout "$ROT_TIMEOUT" python3 "$WS/research/generation_rotation.py" --market upbit \
                --budget "$ROT_BUDGET" --total-budget "$ROT_TOTAL" --state-dir "$STATE" \
                --run-origin "$ORIGIN" --origin-evidence "$OEVID" \
                --db "$LEDGER" --quiet 2>>"$STATE/auto_researcher_err.log")
        RC=$?
        ROT_NOTE=""
    fi
fi

# ── ③-2 P123 기호 회귀 증분 진화 (0원 파이썬, 일반 회차 한정 · 60초 상한 가드)
#   예산 = min(12, 45 - 경과 - 2)초. 하한 4초 미만이면 건너뛴다(셸 상한도 그만큼 줄어든다).
#   엔진은 3시장을 순환 진화하고, 명예의 전당 후보를 OOS 팩으로 채점해 승격 원장(state/p123/promoted.jsonl)에 남긴다.
P123_LINE="p123=-"
P123_DIR="$STATE/p123"
if [ "$P108_SKIP" = "0" ] && [ "$ROT_SKIP" = "1" ] && [ "$P108_LIGHT" = "0" ]; then
    _n2=$(date +%s 2>/dev/null || echo 0)
    _el=$((_n2 - T0))
    [ "$_el" -lt 0 ] && _el=0
    P123_BUDGET=$((45 - _el - 2))
    [ "$P123_BUDGET" -gt 12 ] && P123_BUDGET=12
    if [ "$P123_BUDGET" -ge 4 ]; then
        P123_OUT=$(timeout -k 2 $((P123_BUDGET + 3)) python3 "$WS/research/p123_selfevolve.py" \
            --state "$P123_DIR" --budget "$P123_BUDGET" --quiet 2>>"$STATE/p123_err.log")
        P123_LINE=$(printf '%s' "$P123_OUT" | P123_BUDGET="$P123_BUDGET" python3 -c '
import os, sys, json
raw = sys.stdin.read().strip()
try:
    d = json.loads(raw.splitlines()[-1]) if raw else {}
except Exception:
    d = {}
if not isinstance(d, dict) or not d:
    print("p123=no-json")
else:
    g = d.get("gate") or {}
    b = d.get("build") or {}
    best = d.get("best")
    print("p123=st=%s mk=%s budget=%s cache=%s(b%s) gens=%s/%s life=%s gate=%s/prom%s inv=%s best=%s sec=%s led=%s+%s%s" % (
        "err" if d.get("error") else "ok", d.get("market"), os.environ.get("P123_BUDGET", "-"),
        d.get("cache"), ("%ss" % b.get("sec")) if b else "-",
        d.get("gens"), d.get("gen_total"), d.get("gen_life"),
        (g.get("n") if g else 0), (g.get("promoted") if g else 0), (g.get("inv") or "-"),
        ("%+.4f" % best) if isinstance(best, (int, float)) else "-", d.get("sec"),
        d.get("ledger"), ("+%s" % d.get("ledger_new")) if d.get("ledger_new") else "",
        (" err=" + str(d.get("error"))[:60]) if d.get("error") else ""))
' 2>/dev/null)
        if [ -z "$P123_LINE" ]; then P123_LINE="p123=parse-error"; fi
        printf '%s' "$P123_OUT" > "$STATE/.p123_last.json" 2>/dev/null || true
    else
        P123_LINE="p123=skip(el=${_el}s)"
    fi
else
    # 적재·따라잡기·유지보수 회차는 이미 35~46초를 쓰므로 P123 을 원천 차단(60초 초과 방지).
    if [ "$DEC" = "1" ]; then P123_LINE="p123=skip(maint)";
    elif [ "$CATCHUP" = "1" ]; then P123_LINE="p123=skip(catchup)";
    elif [ "$ROTATE_ROUND" = "1" ]; then P123_LINE="p123=skip(ingest)";
    else P123_LINE="p123=skip"; fi
fi

# ── ④ 요약 1줄 추출
LINE=$(printf '%s' "$OUT" | python3 -c '
import sys, json
raw = sys.stdin.read().strip()
try:
    d = json.loads(raw.splitlines()[-1]) if raw else {}
except Exception:
    d = {}
if not isinstance(d, dict) or not d:
    print("not-run")
else:
    e = d.get("engine") or d
    dfr = d.get("deferred_steps") or []
    print("status=%s new=%s panel=%s tested=%s passed=%s frozen=%s sec=%s ingest=%s rot=%s gen=%s shadow=%s ckpt=%s def=%s stop=%s eval=%s" % (
        e.get("status"), e.get("new_rows"), e.get("panel_total"), e.get("tested"),
        e.get("passed"), len(e.get("frozen") or []), e.get("sec"), e.get("ingest_done"),
        d.get("status"), d.get("new_gen"), (d.get("shadow") or {}).get("registered"),
        d.get("checkpoint_status"), (",".join(str(x) for x in dfr) if dfr else "-"),
        d.get("stop_reason"), (e.get("eval_gate") or ("needed" if d.get("eval_pending") else "-"))))
' 2>/dev/null)
if [ -z "$LINE" ]; then LINE="no-json"; fi
[ "$ROT_SKIP" = "1" ] && LINE="rot=skipped"

if [ "$ROT_SKIP" != "1" ]; then
    printf '%s' "$OUT" > "$STATE/.rot_last.json" 2>/dev/null || true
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
rot = load(".rot_last.json"); prod = load(".prod_last.json")
try: at = (st / ".rot_last_ts").read_text().strip()
except Exception: at = None
try:
    ck_all = json.loads((st / "rotation_checkpoint.json").read_text(encoding="utf-8"))
    ck = (ck_all.get("markets") or {}).get("UP")
except Exception:
    ck = None
doc = dict(at=at, market="UP", status=rot.get("status"), checkpoint_status=rot.get("checkpoint_status"),
           run_status=rot.get("run_status"), rotation_id=rot.get("rotation_id"),
           stop_reason=rot.get("stop_reason"), eval_pending=rot.get("eval_pending"),
           eval_gate=rot.get("eval_gate"), deferred_steps=rot.get("deferred_steps") or [],
           stages=rot.get("stages") or [], budget=rot.get("budget"),
           engine={k: (rot.get("engine") or {}).get(k) for k in (
               "status", "new_rows", "panel_total", "tested", "passed", "sec", "sec_ingest",
               "sec_eval", "ingest_done", "run_key", "eval_needed", "eval_gate",
               "prior_status_of_run_key")},
           error=rot.get("error"), note=rot.get("note"), resume=rot.get("resumed"),
           production=dict(market=prod.get("market"), stage=prod.get("stage"),
                           status=prod.get("status"), sec=prod.get("sec"),
                           detail=(prod.get("detail") or {}) if isinstance(prod.get("detail"), dict) else None),
           checkpoint=ck)
tmp = str(st / "rotation_status.json.tmp")
with open(tmp, "w", encoding="utf-8") as f:
    json.dump(doc, f, ensure_ascii=False, default=str, indent=1)
os.replace(tmp, str(st / "rotation_status.json"))
PY
fi

# 연구 큐 연결용 원장 경로(정보) — P108 이 이미 처리한다.
PROD_LINE=$(printf '%s' "${PROD_OUT:-}" | python3 -c '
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
if [ -z "$PROD_LINE" ]; then PROD_LINE="prod=-"; fi

# ── ⑤ 하트비트
NOW=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$((NOW - T0))
if [ "$ELAPSED" -lt 0 ]; then ELAPSED=0; fi
TS=$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null) || TS="unknown KST"
ST="ok"
if [ "$RC" -eq 124 ]; then ST="timeout"; fi
if [ "$RC" -ne 0 ] && [ "$RC" -ne 124 ]; then ST="rc=$RC"; fi
case "$LINE" in
    *"status=busy_skip"*|*"sqlite_errorcode"*) ST="$ST lock-skip" ;;
esac
if [ "$LINE" = "no-json" ]; then ST="$ST no-json"; fi
# ── ⑤-1 P119 1시간봉 피처 신선도(관측만 · 읽기 전용 · AI 0)
#   `research/.p119/feat_{UP,KR,US}.npz`(P123 기호 회귀·KR/US 1시간봉 Shadow 의 원천)는
#   04시 종합 보고 회차가 `research/.p119/daily_update.py` 로 하루 1회 갱신한다(샌드박스는 research/ 쓰기 불가).
#   여기서는 마지막 봉이 몇 시간 전인지만 읽어 하트비트에 남긴다 — 30시간 넘으면 STALE 로 표시.
#   (이 관측은 어떤 AI 도 깨우지 않는다. 04시 보고서가 update_status.json 의 lag_h 와 함께 읽는다.)
P119_LINE=$(python3 - <<'PYP119' 2>/dev/null
import json, time
now, parts, worst = time.time(), [], 0.0
for m in ("UP", "KR", "US"):
    try:
        d = json.load(open("<WORKSPACE>/research/.p119/build_%s.json" % m, encoding="utf-8"))
        h = (now - int(d["last_ts"])) / 3600.0
        worst = max(worst, h)
        parts.append("%s%.1fh" % (m, h))
    except Exception:
        parts.append("%s?" % m)
print(("p119=STALE(lag=" if worst > 30 else "p119=lag=") + "/".join(parts) + (")" if worst > 30 else ""))
PYP119
)
[ -z "$P119_LINE" ] && P119_LINE="p119=-"

# ── ⑤-2 P108 정체 경보 표시(관측만 · 읽기 전용 · AI 0)
#   엔진이 적재 0행·시험 0건이 6회 연속이면 state/p108_alerts.jsonl 에 경보를 남긴다(#28584 8항).
#   하트비트에 그 사실을 그대로 싣는다 — 새 슬롯 없이 기존 정지 감시·04시 보고가 같은 줄을 본다.
STAG_LINE=$(python3 - <<'PYSTAG' 2>/dev/null
import json, time
from pathlib import Path
p = Path("<WORKSPACE>/scheduled-actions/🔬-자가발전-패턴-연구/state/p108_alerts.jsonl")
try:
    tail = p.read_text(encoding="utf-8").splitlines()[-1:]
    d = json.loads(tail[0]) if tail else {}
except Exception:
    d = {}
if not d:
    print("stag=-")
else:
    at = d.get("at", "")
    try:
        age = (time.time() - time.mktime(time.strptime(at, "%Y-%m-%d %H:%M:%S"))) / 3600.0
    except Exception:
        age = 999.0
    print("stag=%s(%s,%.1fh ago)" % (d.get("alert"), at[5:16], age) if age <= 12 else "stag=- (last %s)" % d.get("alert"))
PYSTAG
)
[ -z "$STAG_LINE" ] && STAG_LINE="stag=-"

LOG="$STATE/check_heartbeat.log"
if [ "$(TZ=Asia/Seoul date '+%M' 2>/dev/null)" = "00" ]; then
    tail -n 2000 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null || rm -f "$LOG.tmp" 2>/dev/null
    tail -n 2000 "$STATE/auto_researcher_err.log" > "$STATE/auto_researcher_err.log.tmp" 2>/dev/null \
        && mv "$STATE/auto_researcher_err.log.tmp" "$STATE/auto_researcher_err.log" 2>/dev/null || true
    tail -n 2000 "$STATE/p108_err.log" > "$STATE/p108_err.log.tmp" 2>/dev/null \
        && mv "$STATE/p108_err.log.tmp" "$STATE/p108_err.log" 2>/dev/null || true
    tail -n 2000 "$STATE/p123_err.log" > "$STATE/p123_err.log.tmp" 2>/dev/null \
        && mv "$STATE/p123_err.log.tmp" "$STATE/p123_err.log" 2>/dev/null || true
fi
# ── ⑤-3 knowledge.db 크기·파트 구간 감시(0원, ~0.5초) — 04시 보고·자동분할이 같은 사실을 본다.
#   `split=mib=<현재>/<한도> due=<0|1> floor=<day_i> parts=<n> cov=<ok|BAD>`
SPLIT_LINE=$(timeout 6 python3 - "$STATE" <<'PYSPLITMON' 2>/dev/null
import json, os, sys
# 파일 크기·매니페스트만 본다(stat 만 — DB 스캔하지 않는다). 회차 시간에 영향 0.
#   전수 구간검사(coverage)는 4시간마다 도는 🗄️-3시장-db-자동분할 이 한다.
sd = sys.argv[1]
db = os.path.join(sd, "knowledge.db")
pd = os.path.join(sd, "knowledge_parts")
mib = os.path.getsize(db) / 1048576 if os.path.exists(db) else -1
try:
    man = json.load(open(os.path.join(pd, "manifest.json"), encoding="utf-8"))
except Exception:
    man = {}
parts = man.get("parts") or []
floor = man.get("floor_day_i")
missing = [p.get("file") for p in parts
           if not os.path.exists(os.path.join(pd, str(p.get("file") or "")))]
cov = "ok" if not missing else "BAD(missing:%d)" % len(missing)
print("split=mib=%d/512 due=%d floor=%s parts=%d cov=%s" % (
    int(mib), 1 if mib >= 400 else 0, floor, len(parts), cov))
PYSPLITMON
)
[ -z "$SPLIT_LINE" ] && SPLIT_LINE="split=err(no-output)"
# 400MiB 도달 또는 구간 검사 실패를 파일로 남긴다(04시 보고·자동분할 액션이 읽는다).
case "$SPLIT_LINE" in
    *"due=1"*|*"cov=BAD"*|*"split=err"*)
        printf '%s\n' "$SPLIT_LINE" > "$STATE/.split_due.json" 2>/dev/null || true ;;
    *) rm -f "$STATE/.split_due.json" 2>/dev/null || true ;;
esac

printf '%s\t%s\t%ss\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\torigin=%s(%s) cu=%s/%s ingest=%s\t%s\t%s\t%s\t%s\n' \
    "$TS" "$ST" "$ELAPSED" "state" "research=$R_ACCESS" "$LINE" "$P108_LINE" "${BN_LINE:--}" "$PROD_LINE" \
    "round=$DEC" "$ROT_NOTE" "$ORIGIN" "$OEVID" "$CATCHUP" "$CATCHUP_INFO" "$ROTATE_ROUND" "$P123_LINE" "$P119_LINE" "$STAG_LINE" "$SPLIT_LINE" >> "$LOG" 2>/dev/null || true

# ── ⑥ Drive VALIDATION 15분 0원 감시(새 파일 → 텔레그램 직송, AI 0원)
_n_drv=$(date +%s 2>/dev/null || echo 0)
_el_drv=$((_n_drv - T0))
[ "$_el_drv" -lt 0 ] && _el_drv=0
if [ "$((50 - _el_drv))" -ge 8 ]; then
    timeout 6 python3 - "$STATE" "$WS/research/.telegram_config.json" <<'PYDRV' >/dev/null 2>&1 || true
import json, os, subprocess, sys, urllib.request
from pathlib import Path

st_dir = Path(sys.argv[1])
tg_cfg_path = Path(sys.argv[2])
seen_path = st_dir / "drive_validation_seen.json"
FOLDER_ID = "1mtJ5J3qEqPoIfhi_zXxMflkPHhysLU1I"

r = subprocess.run(
    ["gog", "--readonly", "drive", "ls", "--parent", FOLDER_ID, "--max", "25"],
    capture_output=True, text=True, timeout=5
)
if r.returncode != 0:
    sys.exit(0)
raw = r.stdout
# Strip external untrusted wrapper if present
lines = [ln for ln in raw.splitlines() if ln.strip().startswith("{")]
if not lines:
    sys.exit(0)
doc = json.loads(lines[-1])
files = ((doc.get("data") or {}).get("files") or []) if doc.get("ok") else []
if not files:
    sys.exit(0)

try:
    seen = json.loads(seen_path.read_text(encoding="utf-8")) if seen_path.exists() else None
except Exception:
    seen = None

cur = {f["id"]: {"name": f.get("name", ""), "mod": f.get("modifiedTime", ""), "url": f.get("webViewLink", "")} for f in files if f.get("id")}

if seen is None:
    tmp = str(seen_path) + ".tmp"
    Path(tmp).write_text(json.dumps(cur, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, seen_path)
    sys.exit(0)

new_items = []
for fid, meta in cur.items():
    prev = seen.get(fid)
    if not prev or prev.get("mod") != meta["mod"]:
        new_items.append(meta)

if new_items and tg_cfg_path.exists():
    tg = json.loads(tg_cfg_path.read_text(encoding="utf-8"))
    tok, cid = tg.get("bot_token"), tg.get("chat_id")
    if tok and cid:
        # Notify only external / collaborator files or up to 5 newest items
        ext = [x for x in new_items if any(x["name"].upper().startswith(p) for p in ("MUSE_", "DOTS_", "MARS_", "GPT_"))]
        targets = ext if ext else new_items
        body_lines = ["📂 [드라이브 VALIDATION 새 파일]"]
        for x in targets[:5]:
            body_lines.append(f"• {x['name']}")
        if len(targets) > 5:
            body_lines.append(f"외 {len(targets)-5}건")
        text = "\n".join(body_lines)
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{tok}/sendMessage",
            data=json.dumps({"chat_id": cid, "text": text}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        urllib.request.urlopen(req, timeout=3).read()

merged = dict(seen)
merged.update(cur)
tmp = str(seen_path) + ".tmp"
Path(tmp).write_text(json.dumps(merged, ensure_ascii=False, indent=1), encoding="utf-8")
os.replace(tmp, seen_path)
PYDRV
fi

case "$LINE" in
    *"status=busy_skip"*) exit 1 ;;
esac
exit 1
