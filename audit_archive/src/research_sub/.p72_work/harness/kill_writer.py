"""72차 P0-1 — SIGKILL 원자 교체 시험용 child.

save_universe 가 임시파일을 다 쓰고 fsync 한 뒤 os.replace 직전에 SIGKILL 된다.
부모는 (a) 목적지 파일이 이전 내용 그대로인지 (b) 반쪽 문서가 목적지에 남지 않는지 확인한다.
"""
from __future__ import annotations

import importlib.util
import json
import os
import signal
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORK = HERE.parent
PATCHED = WORK / "patched"


def load_module(name, file):
    spec = importlib.util.spec_from_file_location(name, file)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def main() -> int:
    dest = Path(sys.argv[1])
    ru = load_module("research_universe", PATCHED / "research_universe.py")
    doc = dict(market="KR", n_requested=150, cutoff_epoch=999, symbols=["NEW" + str(i) for i in range(5000)],
               universe_hash="newhash")

    def killer(src, dst):
        os.kill(os.getpid(), signal.SIGKILL)

    ru.os.replace = killer
    ru.save_universe(doc, dest)
    print("unreachable")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
