#!/bin/sh
# 전체 상시 누적 DB 자동 분할 — 조건 감시(0원, AI 호출 0).
#   임계치를 넘은 라이브 DB 가 있으면 exit 0 으로 사실을 넘기고, 없으면 exit 1(quiet).
#   여기서는 DB 를 절대 바꾸지 않는다(분할은 액션 본문이 research/db_auto_rotate_3m.py 로 수행).
#
#   2026-12-13 추가: 파생 캐시 자동 정리(정욱님 "자동으로 필요없는 건 정리").
#     · 검사 단계는 **스캔만** 한다(검사 환경은 state/ 외 읽기 전용이라 삭제 불가).
#     · 하루 한 번(--pass-interval-h 20) 재개형 패스, 회차 예산 30초 → 패스가 끝나 있으면 즉시 종료.
#     · 삭제할 후보가 있으면 state/cache_autoclean.json 의 pending 에 남기고 exit 0 으로 알린다.
#       실제 삭제는 런 본문이 `research/cache_autoclean.py --apply-pending` 한 줄로 수행한다.
#     · 스캔·정리 모두 AI·네트워크 호출 0. 오류일 때만 exit 2(알림).
#
#   2026-12-12 확장(정욱님 "싹다 500언더로해서 연속되게해"):
#     · 3시장 1분봉(upbit_1m·kr_1m·us_1m, 임계치 400MiB)
#     · + 업비트 호가 고빈도(upbit_ob_hf.db, 390MiB) · 마이크로구조(upbit_micro.db, 390MiB)
#     · 목표는 **모든 파일 500MiB 미만**. 파일 상한 512MiB(ulimit -f)에 닿으면 쓰기가 깨진다.
#   2026-12-13 추가(정욱님 "p108·knowledge 분할도 착수해 줘"):
#     · p108 연구 원장(p108_engine.db, 390MiB) — 최근 21일 라이브 + 45일/390MiB 파트.
#       분할 엔진은 `research/p108_split.py`, 통합 조회는 `research/p108_history.py`.
#     · 세대교체 원장(knowledge.db, 400MiB) — 최근 21일 라이브 + `knowledge_parts/` 파트.
#       분할 엔진은 `research/knowledge_split.py`(재구축 후 원자 교체), 통합 조회는 `research/knowledge_parts.py`.
set +e
python3 - <<'PY'
import glob
import json
import os
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
DANGER_MIB = 480.0
STATE = Path("state")
STATE.mkdir(exist_ok=True)
# (코드, 라이브 DB 상대경로, 임계치 MiB, 아카이브 디렉터리 상대경로, 매니페스트 파일명)
MARKETS = [
    ("UP", "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db", 400.0,
     "scheduled-actions/📈-업비트-모의투자-분석/state/archive", "up_history_manifest.json"),
    ("KR", "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", 400.0,
     "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive", "kr_history_manifest.json"),
    ("US", "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", 400.0,
     "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive", "us_history_manifest.json"),
    ("OB", "scheduled-actions/⚡-업비트-호가-고빈도-수집/state/upbit_ob_hf.db", 390.0,
     "scheduled-actions/⚡-업비트-호가-고빈도-수집/state/archive", "ob_history_manifest.json"),
    ("MICRO", "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db", 390.0,
     "scheduled-actions/📈-업비트-모의투자-분석/state/archive", "micro_history_manifest.json"),
    ("P108", "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db", 390.0,
     "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_archive", "p108_history_manifest.json"),
]
ROOT = Path(os.environ.get("WORKSPACE_DIR") or "/workspace")

out = {"at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
       "policy": "keep_all_split_under_500mib", "danger_mib": DANGER_MIB,
       "markets": [], "over": [], "danger": [], "missing": []}
rc = 1
for code, rel, thr, arch_rel, man_name in MARKETS:
    p = ROOT / rel
    rec = {"market": code, "path": rel, "threshold_mib": thr}
    if not p.exists():
        rec["error"] = "missing_live_db"
        out["missing"].append(code)
        rc = 2
        out["markets"].append(rec)
        continue
    st = p.stat()
    mib = round(st.st_size / 1048576, 2)
    rec.update({"mib": mib, "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST)
                .strftime("%Y-%m-%d %H:%M:%S")})
    # 상태 파일은 읽기만(있으면 마지막 단계·교체시각을 사실로 첨부)
    stf = ROOT / rel.rsplit("/", 1)[0] / ".dbrotate" / "state.json"
    stf2 = ROOT / rel.rsplit("/", 1)[0] / ".dbrotate" / ("state_%s.json" % code.lower())
    stf3 = ROOT / rel.rsplit("/", 1)[0] / ".p108split" / "state.json"   # P108 전용
    for cand in (stf2, stf, stf3):
        if cand.exists():
            try:
                s = json.loads(cand.read_text(encoding="utf-8"))
                rec["last_phase"] = s.get("phase")
                rec["last_cutoff"] = s.get("cutoff_day")
                rec["last_swap_at"] = (s.get("swap") or {}).get("at")
            except Exception:
                pass
            break
    # 이력 파트 수·용량(공간 3단계 원칙의 '현재 원자료' 규모 — 삭제하지 않는다)
    try:
        arch = ROOT / arch_rel
        if arch.is_dir():
            dbs = sorted(glob.glob(str(arch / "*.db")))
            rec["archive_dir_files"] = len(dbs)   # 디렉터리 전체(UP·MICRO 는 같은 폴더를 공유)
            rec["archive_dir_mib"] = round(sum(os.path.getsize(f) for f in dbs) / 1048576, 1)
            mp = arch / man_name
            if mp.exists():
                man = json.loads(mp.read_text(encoding="utf-8"))
                plist = man.get("parts") or man.get("history_files") or []
                rec["parts"] = len(plist)
                rec["parts_mib"] = round(sum(
                    os.path.getsize(arch / Path(x).name) for x in plist
                    if (arch / Path(x).name).exists()) / 1048576, 1)
    except Exception:
        pass
    if mib >= thr:
        out["over"].append(code)
        rc = 0
    if mib >= DANGER_MIB:
        out["danger"].append(code)
    out["markets"].append(rec)

# ── KNOWLEDGE(🔬-자가발전-패턴-연구 연구 원장) — 감시만. 분할 엔진은 research/knowledge_split.py.
#    매니페스트 파트가 **dict 목록**({"file": ...})이라 공통 루프와 형식이 달라 따로 계산한다(2026-12-13 추가).
kn_rel = "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
kn_thr = 400.0
kn_dir = ROOT / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge_parts"
knp = ROOT / kn_rel
rec = {"market": "KNOWLEDGE", "path": kn_rel, "threshold_mib": kn_thr}
if not knp.exists():
    rec["error"] = "missing_live_db"
    out["missing"].append("KNOWLEDGE")
    rc = 2
else:
    st_k = knp.stat()
    mib_k = round(st_k.st_size / 1048576, 2)
    rec.update({"mib": mib_k, "mtime_kst": datetime.fromtimestamp(st_k.st_mtime, KST)
                .strftime("%Y-%m-%d %H:%M:%S")})
    try:
        man = json.loads((kn_dir / "manifest.json").read_text(encoding="utf-8"))
        names = [(p.get("file") if isinstance(p, dict) else p) for p in (man.get("parts") or [])]
        rec["parts"] = len(names)
        rec["parts_mib"] = round(sum(os.path.getsize(str(kn_dir / n)) for n in names
                                     if (kn_dir / n).exists()) / 1048576, 1)
        rec["floor_day_i"] = man.get("floor_day_i")
        rec["last_split_at"] = ((man.get("splits") or [{}])[-1] or {}).get("at")
    except Exception:
        pass
    if mib_k >= kn_thr:
        out["over"].append("KNOWLEDGE")
        rc = 0
    if mib_k >= DANGER_MIB:
        out["danger"].append("KNOWLEDGE")
out["markets"].append(rec)

out["need_split"] = bool(out["over"])
try:
    tmp = STATE / "last_check.json.tmp"
    tmp.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, STATE / "last_check.json")
except Exception as exc:
    sys.stderr.write("state write failed: %s\n" % exc)
    rc = 2
if rc == 2:
    sys.stderr.write("DB 상태 확인 실패: %s\n" % json.dumps(
        {"missing": out["missing"]}, ensure_ascii=False))
print(json.dumps(out, ensure_ascii=False))
sys.exit(rc)
PY
DB_RC=$?

# ── 파생 캐시 자동 정리: 검사 단계는 스캔만(0원). 삭제는 런에서 --apply-pending.
D=$(cd "$(dirname "$0")" && pwd)
WS=${WORKSPACE_DIR:-/workspace}
mkdir -p "$D/state" 2>/dev/null
python3 "$WS/research/cache_autoclean.py" --quiet --budget-s 30 \
    --state "$D/state/cache_autoclean.json" \
    --corpus-cache "$D/state/cache_autoclean_corpus.txt" \
    --log-dir "$D/state/cache_autoclean_logs" \
    --json "$D/state/cache_autoclean_scan.json" \
    >/dev/null 2>"$D/state/cache_autoclean.err"
AC_RC=$?
if [ -s "$D/state/cache_autoclean.err" ]; then
    tail -c 800 "$D/state/cache_autoclean.err" >&2
fi

AC_RC="$AC_RC" DB_RC="$DB_RC" python3 - "$D" <<'PY'
import json
import os
import sys

D = sys.argv[1]
state = os.path.join(D, "state")
try:
    scan = json.load(open(os.path.join(state, "cache_autoclean.json"), encoding="utf-8"))
except Exception:
    scan = {}
run = scan.get("last_run") or {}
pending = (scan.get("pending") or {}).get("candidates") or []
ac = {
    "pass_due": run.get("pass_due"),
    "units": run.get("units"), "units_done": run.get("units_done"),
    "pass_complete": run.get("pass_complete"),
    "candidates": run.get("candidates"), "candidate_gib": run.get("candidate_gib"),
    "pending": len(pending), "pending_gib": round(sum(c.get("size", 0) for c in pending) / 2 ** 30, 3),
    "error": run.get("error"), "skipped_reason": run.get("skipped_reason"),
    "totals": scan.get("totals"), "at": run.get("at"), "rc": os.environ.get("AC_RC"),
}
try:
    p = os.path.join(state, "last_check.json")
    d = json.load(open(p, encoding="utf-8"))
    d["cache_autoclean"] = ac
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)
except Exception as exc:
    sys.stderr.write("cache_autoclean state merge failed: %s\n" % exc)
print(json.dumps({"cache_autoclean": ac}, ensure_ascii=False))
ac_rc = int(os.environ.get("AC_RC") or 0)
db_rc = int(os.environ.get("DB_RC") or 0)
if ac_rc == 2:
    sys.stderr.write("cache_autoclean 실패(exit 2) — %s\n" % (ac.get("error") or "자세한 원인은 state/cache_autoclean.err"))
    sys.exit(0 if db_rc == 0 else 2)
# 행은 **패스가 끝났고 지울 게 있을 때**만 연다(패스 중간에는 0원으로 모으기만).
# 너무 많이 쌓이면(>=150개 또는 >=2GiB) 기다리지 않고 연다.
big = len(pending) >= 150 or ac.get("pending_gib", 0) >= 2.0
if (ac.get("pass_complete") and len(pending) > 0) or big:
    sys.exit(0)
sys.exit(db_rc)
PY
