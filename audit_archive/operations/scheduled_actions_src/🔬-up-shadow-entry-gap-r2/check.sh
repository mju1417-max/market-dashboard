#!/bin/sh
# 🔬 ENTRY_GAP R2 Shadow 전진 — 5분마다 무과금(AI 0원)으로 UP_GEN3_ENTRY_GAP_R2 사전등록 Shadow를 측정한다.
#
# 규약
#   · 정상 회차(신규 후보 0건 포함): exit 1 (quiet). AI 를 깨우지 않는다.
#   · 판정이 바뀌는 회차만 exit 0(열림): verdict 가 running → stop_discard / pass_candidate_promotion.
#   · 오류(runner 비정상 종료·status 미갱신·JSON 파싱 실패): exit 2 → 복구 turn.
#   · 쓰기는 자기 state/ 안에서만. GEN3 장부·업비트 1분봉 DB 는 read-only 로만 읽는다.
#   · 실주문·실거래·예산·동결 전략 변경 0. 임계·판정 규칙 변경 0(바꾸려면 새 사전등록).
#
# 실행 기록: state/check_heartbeat.log — 예약시각·수집 건수·판정 1줄/회차
D=$(cd "$(dirname "$0")" && pwd)
STATE="$D/state"
mkdir -p "$STATE" 2>/dev/null || true
LOG="$STATE/runner.log"
OUT="$STATE/.tick.json"
: > "$OUT" 2>/dev/null || true
PYTHONDONTWRITEBYTECODE=1
export PYTHONDONTWRITEBYTECODE
START=$(date +%s 2>/dev/null || echo 0)

timeout -k 2 55 python3 "$D/runner/shadow_entry_gap.py" --run --state "$STATE" > "$OUT" 2>> "$LOG"
RC=$?
[ -f "$OUT" ] && cat "$OUT" >> "$LOG" 2>/dev/null || true

# 로그 회전(최근 600줄)
if [ -f "$LOG" ]; then
    tail -n 600 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null \
        || rm -f "$LOG.tmp" 2>/dev/null
fi

END=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$(( END - START ))

if [ $RC -ne 0 ]; then
    printf 'shadow-entry-gap FAILED rc=%s elapsed=%ss — state/runner.log 확인\n' "$RC" "$ELAPSED" >&2
    python3 - "$STATE" "$START" "$END" "$ELAPSED" "runner_rc=$RC" <<'PY' 2>/dev/null || true
import datetime, json, os, sys
state, t0, t1, elapsed, reason = sys.argv[1:6]
rec = dict(at=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), started=int(t0), ended=int(t1),
           elapsed_s=int(elapsed), outcome="alarm", reason=reason)
try:
    with open(os.path.join(state, "check_heartbeat.log"), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
except OSError:
    pass
PY
    exit 2
fi

# 이번 회차 검증 + 판정 전이 점검
python3 - "$STATE" "$START" "$END" "$ELAPSED" <<'PY'
import datetime, json, os, sys, time

state, t0, t1, elapsed = sys.argv[1:5]
KST = datetime.timezone(datetime.timedelta(hours=9))
now = time.time()


def die(msg):
    print(msg, file=sys.stderr)
    sys.exit(3)


sp = os.path.join(state, "shadow_entry_gap_status.json")
if not os.path.exists(sp):
    die("status missing: %s" % sp)
try:
    st = json.load(open(sp, encoding="utf-8"))
except Exception as exc:
    die("status unreadable: %s:%s" % (type(exc).__name__, exc))
try:
    at = datetime.datetime.strptime(str(st.get("at_kst"))[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST)
except Exception:
    die("at_kst unreadable: %r" % st.get("at_kst"))
age = now - at.timestamp()
if age > 300 or age < -60:
    die("status stale: at_kst=%s age=%ss" % (st.get("at_kst"), int(age)))
if (st.get("input") or {}).get("gen3_rows") is None:
    die("status missing input.gen3_rows")
if not (st.get("judgement") or {}).get("verdict"):
    die("status missing judgement.verdict")
store = os.path.join(state, "shadow_entry_gap.jsonl")
n_store = 0
if os.path.exists(store):
    with open(store, encoding="utf-8") as fh:
        n_store = sum(1 for line in fh if line.strip())
n_cand = int((st.get("cycle") or {}).get("n_candidates") or 0)
if n_cand and n_store == 0:
    die("store empty while candidates exist (n_candidates=%d)" % n_cand)

verdict = (st.get("judgement") or {}).get("verdict")
cyc = st.get("cycle") or {}
arms = st.get("arms") or {}
cand = (st.get("candidates") or {}).get("judgement") or {}
cv = {k: (v or {}).get("verdict") for k, v in cand.items()}
# 89차 후속 F팔(EARLY_CAPTURE_R1) — 같은 규칙으로 판정 전이를 감시한다(A~E 키는 그대로).
_ec = (st.get("early_capture") or {}).get("judgement") or {}
if _ec.get("verdict"):
    cv["F_EARLY_CAPTURE_R1"] = _ec["verdict"]
n_mat = (st.get("judgement") or {}).get("n_matured")
n_blk = (st.get("judgement") or {}).get("n_blocks")
jh = os.path.join(state, ".judgement.json")
prev = None
prev_c = {}
notified_discard = set()
if os.path.exists(jh):
    try:
        _p = json.load(open(jh, encoding="utf-8")) or {}
        prev = _p.get("verdict")
        prev_c = _p.get("candidate_verdicts") or {}
        notified_discard = set(_p.get("notified_discard") or [])
    except Exception:
        prev, prev_c, notified_discard = None, {}, set()

fired = bool(prev and verdict != prev and verdict in ("stop_discard", "pass_candidate_promotion")
             and not (verdict == "stop_discard" and "MAIN" in notified_discard))
# 89차: 신규 후보(D·E)의 판정 전이도 같은 규칙으로 연다(이미 stop_discard 알림 완료된 팔 재알림 차단).
_cfired = sorted(k for k, v in cv.items()
                 if prev_c.get(k) and v != prev_c.get(k)
                 and v in ("stop_discard", "pass_candidate_promotion")
                 and not (v == "stop_discard" and k in notified_discard))
fired = bool(fired or _cfired)
if verdict == "stop_discard" and fired:
    notified_discard.add("MAIN")
for _k in _cfired:
    if cv.get(_k) == "stop_discard":
        notified_discard.add(_k)
try:
    with open(jh, "w", encoding="utf-8") as fh:
        json.dump(dict(at=st.get("at_kst"), verdict=verdict, n_matured=n_mat, n_blocks=n_blk,
                       candidate_verdicts=cv, notified_discard=sorted(notified_discard)), fh, ensure_ascii=False)
except OSError:
    pass
reason = (("verdict_transition %s->%s" % (prev, verdict)) if (prev and verdict != prev and verdict in
                                                              ("stop_discard", "pass_candidate_promotion"))
          else ("candidate_verdict_transition %s" % ",".join(_cfired) if _cfired else "ok"))

rec = dict(at=datetime.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
           started=int(t0), ended=int(t1), elapsed_s=int(elapsed),
           outcome=("fired" if fired else "quiet"), reason=reason,
           candidates=cyc.get("n_candidates"), entered_B=(arms.get("B") or {}).get("entered"),
           entered_A=(arms.get("A") or {}).get("entered"),
           cancelled=(st.get("cancelled") or {}).get("n_cancelled"),
           matured=n_mat, blocks=n_blk, verdict=verdict, store_rows=n_store,
           cand_pool=(st.get("candidates") or {}).get("n_pool"),
           cand_entered={k: (((st.get("candidates") or {}).get("arms") or {}).get(k) or {}).get("entered")
                         for k in cv if k in ((st.get("candidates") or {}).get("arms") or {})},
           cand_verdicts=cv,
           early_capture={"entries": (st.get("early_capture") or {}).get("cycle", {}).get("n_entries"),
                          "matured": (st.get("early_capture") or {}).get("cycle", {}).get("n_matured"),
                          "entered": ((st.get("early_capture") or {}).get("arms") or {}).get("F_EARLY_CAPTURE_R1", {}).get("entered"),
                          "captured": ((st.get("early_capture") or {}).get("capture") or {}).get("captured")},
           first_eval_due=(cyc.get("first_eval_due_kst")), diagnosis=(st.get("diagnosis") or {}).get("reason"))
try:
    with open(os.path.join(state, "check_heartbeat.log"), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
except OSError:
    pass

if fired:
    print("[ENTRY_GAP R2 Shadow] 판정 전이 %s → %s | 성숙 %s/200 · 블록 %s/10 | 후보 %s · 진입 B %s/A %s · 취소 %s"
          % (prev, verdict, n_mat, n_blk, cyc.get("n_candidates"),
             (arms.get("B") or {}).get("entered"), (arms.get("A") or {}).get("entered"),
             (st.get("cancelled") or {}).get("n_cancelled")))
    if _cfired:
        for _k in _cfired:
            _j = (cand.get(_k) or {})
            print("[89차 신규 후보] %s 판정 %s → %s | 성숙 %s/200 · 블록 %s/10 · 델타 %s%%p"
                  % (_k, prev_c.get(_k), _j.get("verdict"), _j.get("n_matured"), _j.get("n_blocks"),
                     _j.get("delta_pp_vs_base")))
    print("status: %s" % sp)
    sys.exit(0)
sys.exit(1)
PY
RC2=$?

if [ $RC2 -eq 0 ]; then
    exit 0
elif [ $RC2 -eq 1 ]; then
    exit 1
fi
printf 'shadow-entry-gap verify FAILED rc=%s elapsed=%ss — state/runner.log 확인\n' "$RC2" "$ELAPSED" >&2
python3 - "$STATE" "$START" "$END" "$ELAPSED" "verify_rc=$RC2" <<'PY' 2>/dev/null || true
import datetime, json, os, sys
state, t0, t1, elapsed, reason = sys.argv[1:6]
rec = dict(at=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), started=int(t0), ended=int(t1),
           elapsed_s=int(elapsed), outcome="alarm", reason=reason)
try:
    with open(os.path.join(state, "check_heartbeat.log"), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
except OSError:
    pass
PY
exit 2
