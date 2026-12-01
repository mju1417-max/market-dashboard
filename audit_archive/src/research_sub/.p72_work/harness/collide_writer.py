"""72차 P0-1 — 동시 writer 충돌 시험용 child.

원본(`path.with_suffix('.tmp')`)은 같은 경로에 동시에 쓰는 두 프로세스가 임시파일 이름을 공유한다.
패치본은 mkstemp 고유 임시파일 + 원자 교체를 쓴다. 같은 목적지에 여러 프로세스가 동시에 저장해
(a) 실패 건수 (b) 목적지 JSON 유효성 (c) 남은 임시파일 수 를 부모가 비교한다.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORK = HERE.parent


def load_module(name, file):
    spec = importlib.util.spec_from_file_location(name, file)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def main() -> int:
    mode, dest, idx = sys.argv[1], Path(sys.argv[2]), int(sys.argv[3])
    base = WORK / ("orig" if mode == "orig" else "patched")
    ru = load_module("research_universe", base / "research_universe.py")
    doc = dict(market="KR", n_requested=150, cutoff_epoch=idx,
               symbols=[f"W{idx}_{i}" for i in range(3000)], universe_hash=f"h{idx}")
    try:
        ru.save_universe(doc, dest)
        print(json.dumps(dict(idx=idx, ok=True)))
    except Exception as exc:
        print(json.dumps(dict(idx=idx, ok=False, error=f"{type(exc).__name__}: {exc}")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
