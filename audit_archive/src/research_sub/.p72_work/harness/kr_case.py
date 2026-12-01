"""72차 P0-1 격리검증 케이스 러너 — 원본/패치 모듈을 샌드박스 경로에서 실행한다.

표준 출력으로 결과 JSON 1개만 낸다(부가 로그는 stderr).
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import sys
import time
import traceback
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORK = HERE.parent                      # research/.p72_work
ORIG = WORK / "orig"
PATCHED = WORK / "patched"


def load_module(name: str, file: Path):
    spec = importlib.util.spec_from_file_location(name, file)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def doc_fingerprint(doc: dict) -> dict:
    syms = list(doc.get("symbols") or [])
    return dict(n=len(syms), symbols=syms,
                symbols_sha256=hashlib.sha256("\n".join(syms).encode()).hexdigest(),
                universe_hash=doc.get("universe_hash"),
                cutoff_epoch=doc.get("cutoff_epoch"), cutoff_kst=doc.get("cutoff_kst"),
                created_at=doc.get("created_at"), market=doc.get("market"),
                n_picked=doc.get("n_picked"), n_pool=doc.get("n_pool"))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=("orig", "patched"), required=True)
    ap.add_argument("--sandbox", type=Path, required=True)
    ap.add_argument("--state", type=Path, required=True)
    ap.add_argument("--action", choices=("universe", "save", "load", "import"), required=True)
    ap.add_argument("--n", type=int, default=150)
    ap.add_argument("--take", type=int, default=60)
    ap.add_argument("--doc-size", type=int, default=0)
    ap.add_argument("--path", type=Path)
    args = ap.parse_args()

    # ── EROFS 재현 훅(환경변수 RO_ROOTS 가 있을 때만)
    sys.path.insert(0, str(HERE))
    import ro_sim
    ro_roots = ro_sim.install()

    out = dict(mode=args.mode, action=args.action, sandbox=str(args.sandbox),
               ro_roots=ro_roots, ok=False)
    t0 = time.monotonic()
    try:
        ru = load_module("research_universe", (ORIG if args.mode == "orig" else PATCHED)
                         / "research_universe.py")
        ru.RES = args.sandbox                     # 기본 캐시 경로 = <sandbox>/reports/...
        out["ru_file"] = ru.__file__
        out["ru_res"] = str(ru.RES)
        pc = None
        if args.mode == "patched":
            pc = load_module("production_connected", PATCHED / "production_connected.py")
            assert pc.RU is ru, "production_connected 가 패치된 research_universe 를 쓰지 않는다"

        if args.action == "import":
            out.update(ok=True, detail="import ok")
        elif args.action == "universe":
            if args.mode == "orig":
                doc = ru.load_or_build("KR", args.n)
                syms = list(doc["symbols"][:args.take])
            else:
                db = args.state / "knowledge.db"
                syms = pc.universe_symbols("KR", args.take, db_path=str(db))
                doc = ru.load_or_build("KR", args.n, path=pc._universe_cache_path("KR", args.n, str(db)))
            out.update(ok=True, symbols=syms, fp=doc_fingerprint(doc),
                       cache=str(Path(getattr(ru, "RES")) / "reports"
                                 / f"universe_KR_{args.n}_20261120.json"))
        elif args.action == "save":
            doc = dict(market="KR", n_requested=args.n, cutoff_epoch=1, cutoff_kst="x",
                       symbols=[f"SYM{i:03d}" for i in range(args.doc_size or 150)],
                       universe_hash="deadbeef")
            p = ru.save_universe(doc, Path(args.path))
            out.update(ok=True, saved_to=str(p))
        elif args.action == "load":
            d = ru.load_or_build("KR", args.n, path=Path(args.path),
                                 seed_from=(Path(os.environ["SEED_FROM"])
                                            if os.environ.get("SEED_FROM") else None))
            out.update(ok=True, fp=doc_fingerprint(d))
    except Exception as exc:
        out.update(ok=False, error=f"{type(exc).__name__}: {exc}",
                   errno=getattr(exc, "errno", None),
                   tb=traceback.format_exc().splitlines()[-6:])
    out["sec"] = round(time.monotonic() - t0, 2)
    print(json.dumps(out, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
