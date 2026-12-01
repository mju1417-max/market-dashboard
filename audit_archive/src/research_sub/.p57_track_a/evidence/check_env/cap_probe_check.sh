#!/bin/sh
# 57차 트랙A 항목2 실측용 임시 프로브 (등록하지 않음).
# 남기는 것: 실행환경 도구 유무/경로, fcntl.flock 사용 가능 여부, 1초 박동(벽시계 상한 측정).
D=$(cd "$(dirname "$0")" && pwd)
STATE="$D/state"
mkdir -p "$STATE" 2>/dev/null || exit 2

{
    echo "now=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "cwd=$(pwd)"
    echo "flock=$(command -v flock 2>/dev/null)"
    echo "flock_version=$(flock --version 2>&1 | head -n 1)"
    echo "mktemp=$(command -v mktemp 2>/dev/null)"
    echo "timeout=$(command -v timeout 2>/dev/null)"
    echo "date=$(command -v date 2>/dev/null)"
    echo "tail=$(command -v tail 2>/dev/null)"
    echo "od=$(command -v od 2>/dev/null)"
    echo "python3=$(command -v python3 2>/dev/null)"
    echo "sh=$(readlink /proc/$$/exe 2>/dev/null)"
    echo "PATH=$PATH"
} > "$STATE/env.txt" 2>&1

# sh 수준에서도 flock 이 실제로 잡히는지(경로 존재만으로 판정하지 않는다)
if command -v flock >/dev/null 2>&1; then
    if ( exec 8>"$STATE/.sh_probe.lock" && flock -w 2 8 && echo "sh_flock_ok"; ) > "$STATE/sh_flock.txt" 2>&1; then
        echo "sh_flock_rc=0" >> "$STATE/sh_flock.txt"
    else
        echo "sh_flock_rc=fail" >> "$STATE/sh_flock.txt"
    fi
else
    echo "sh_flock_missing" >> "$STATE/sh_flock.txt"
fi

# mktemp 로 이 state 디렉터리에 고유 임시파일을 만들 수 있는지(샌드박스 쓰기 범위 확인)
if tmp=$(mktemp "$STATE/.probe.XXXXXX" 2>/dev/null); then
    echo "mktemp_state_ok=$tmp" > "$STATE/mktemp.txt"
    rm -f "$tmp"
else
    echo "mktemp_state_fail" > "$STATE/mktemp.txt"
fi

python3 - "$STATE" <<'PY'
import json, os, sys, time
state = sys.argv[1]
res = {}
try:
    import fcntl
    f = open(os.path.join(state, ".py_probe.lock"), "w")
    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    res["fcntl_locked"] = True
    fcntl.flock(f, fcntl.LOCK_UN)
    f.close()
except Exception as exc:  # noqa: BLE001
    res["fcntl_locked"] = False
    res["error"] = repr(exc)
open(os.path.join(state, "fcntl.json"), "w").write(json.dumps(res))

t0 = time.time()
with open(os.path.join(state, "hb.jsonl"), "a") as h:
    i = 0
    while time.time() - t0 < 75.0:
        h.write(json.dumps({"i": i, "elapsed": round(time.time() - t0, 2), "wall": round(time.time(), 3)}) + "\n")
        h.flush()
        i += 1
        time.sleep(1.0)
open(os.path.join(state, "done.json"), "w").write(json.dumps({"elapsed": round(time.time() - t0, 2)}))
PY

echo "probe done"
exit 0
