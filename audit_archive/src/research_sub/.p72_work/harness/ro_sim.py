"""72차 P0-1 격리검증 — 예약 샌드박스의 read-only 파일시스템(EROFS) 재현.

예약 실행(check.sh)은 자기 state/ 밖이 읽기전용이라 `research/reports` 쓰기가
`OSError: [Errno 30] Read-only file system` 으로 실패한다. 이 작업공간 셸은 root 가 없어
실제 ro 마운트를 만들 수 없으므로, 감사 훅(audit hook)으로 지정한 경로 아래의 **쓰기 시도**만
같은 errno 30 으로 거절한다. 읽기·다른 경로 쓰기는 그대로 통과한다.

환경변수 RO_ROOTS: 콜론으로 구분한 접두 경로들.
"""
from __future__ import annotations

import os
import sys

_WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC


def _under(path: str, roots: list[str]) -> bool:
    try:
        p = os.path.realpath(path)
    except Exception:
        p = path
    return any(p == r or p.startswith(r.rstrip("/") + "/") for r in roots)


def install() -> list[str]:
    roots = [os.path.realpath(x) for x in os.environ.get("RO_ROOTS", "").split(":") if x]
    if not roots:
        return []

    def hook(event: str, args) -> None:
        if event == "open":
            path, mode, flags = args
            if isinstance(path, int):
                return
            writing = False
            if isinstance(mode, str):
                writing = any(c in mode for c in "wax+")
            elif isinstance(flags, int):
                writing = bool(flags & _WRITE_FLAGS)
            if writing and _under(str(path), roots):
                raise OSError(30, "Read-only file system", str(path))
        elif event in ("os.rename", "os.remove", "os.mkdir", "os.rmdir", "os.chmod", "os.utime"):
            for path in args[:2]:
                if isinstance(path, (str, bytes)) and not isinstance(path, int) \
                        and _under(str(path), roots):
                    raise OSError(30, "Read-only file system", str(path))

    sys.addaudithook(hook)
    return roots
