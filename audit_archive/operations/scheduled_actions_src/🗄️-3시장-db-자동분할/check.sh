#!/bin/sh
# 3시장 1분봉 DB 자동 분할 — 조건 감시(0원, AI 호출 0).
# 400MiB 이상인 라이브 DB 가 있으면 exit 0 으로 사실을 넘기고, 없으면 exit 1(quiet).
# 여기서는 DB 를 절대 바꾸지 않는다(분할은 액션 본문이 research/db_auto_rotate_3m.py 로 수행).
set +e
python3 - <<'PY'
import json
import os
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
THRESHOLD_MIB = 400.0
DANGER_MIB = 480.0
STATE = Path("state")
STATE.mkdir(exist_ok=True)
MARKETS = [
    ("UP", "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"),
    ("KR", "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"),
    ("US", "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"),
]
ROOT = Path(os.environ.get("WORKSPACE_DIR") or "/workspace")

out = {"at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
       "threshold_mib": THRESHOLD_MIB, "markets": [], "over": [], "danger": [], "missing": []}
rc = 1
for code, rel in MARKETS:
    p = ROOT / rel
    rec = {"market": code, "path": rel}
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
    if stf.exists():
        try:
            s = json.loads(stf.read_text(encoding="utf-8"))
            rec["last_phase"] = s.get("phase")
            rec["last_cutoff"] = s.get("cutoff_day")
            rec["last_swap_at"] = (s.get("swap") or {}).get("at")
        except Exception:
            pass
    if mib >= THRESHOLD_MIB:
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
