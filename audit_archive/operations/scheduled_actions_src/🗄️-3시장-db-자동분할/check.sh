#!/bin/sh
# 전체 상시 누적 DB 자동 분할 — 조건 감시(0원, AI 호출 0).
#   임계치를 넘은 라이브 DB 가 있으면 exit 0 으로 사실을 넘기고, 없으면 exit 1(quiet).
#   여기서는 DB 를 절대 바꾸지 않는다(분할은 액션 본문이 research/db_auto_rotate_3m.py 로 수행).
#
#   2026-12-12 확장(정욱님 "싹다 500언더로해서 연속되게해"):
#     · 3시장 1분봉(upbit_1m·kr_1m·us_1m, 임계치 400MiB)
#     · + 업비트 호가 고빈도(upbit_ob_hf.db, 390MiB) · 마이크로구조(upbit_micro.db, 390MiB)
#     · 목표는 **모든 파일 500MiB 미만**. 파일 상한 512MiB(ulimit -f)에 닿으면 쓰기가 깨진다.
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
    for cand in (stf2, stf):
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
