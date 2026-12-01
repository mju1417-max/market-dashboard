"""72차 P0-1 — stage_rotate 통합 격리 시험.

실제 generation_rotation(GR.rotate) 은 원장에 쓰므로, 회전 엔진만 스텁으로 바꿔
**유니버스 경로 처리 + AR.set_universe + prod_universe_*.json 쓰기**가 읽기전용 reports 에서
어떻게 동작하는지 본다. 스텁이 받은 인자도 그대로 기록한다.
"""
from __future__ import annotations

import importlib.util
import json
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
    mode, sandbox, state = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])
    base = WORK / ("orig" if mode == "orig" else "patched")
    sys.path.insert(0, str(HERE))
    import ro_sim
    ro_roots = ro_sim.install()

    ru = load_module("research_universe", base / "research_universe.py")
    ru.RES = sandbox
    pc = load_module("production_connected", base / "production_connected.py")
    assert pc.RU is ru

    calls = {}
    real_rotate = pc.GR.rotate

    def fake_rotate(db, market=None, budget=None, quiet=True, total_budget=None, state_dir=None):
        calls["rotate_args"] = dict(db=db, market=market, budget=budget,
                                    total_budget=total_budget, state_dir=state_dir)
        return dict(status="ok", engine_status="completed", new_gen=2, tested=272, passed=0,
                    engine=dict(new_rows=0, panel_total=1), shadow=dict(registered=0, scan=0),
                    rotation_id="ROT_TEST", sec=0.1)

    set_calls = []
    real_set = pc.AR.set_universe

    def fake_set(u):
        set_calls.append(u)
        return None

    pc.GR.rotate = fake_rotate
    pc.AR.set_universe = fake_set
    out = dict(mode=mode, ro_roots=ro_roots, ok=False)
    try:
        res = pc.stage_rotate(None, "KR", 16.0, lambda *a: None, db_path=str(state / "knowledge.db"))
        env = pc.os.environ.get("AR_UNIVERSE_FILE")
        pfile = state / "prod_universe_KR.json"
        out.update(ok=True, result=res, rotate_calls=calls,
                   set_universe=[{k: len(v) for k, v in c.items()} for c in set_calls],
                   set_universe_first60=(set_calls[0].get("KR", [])[:5] if set_calls else None),
                   ar_universe_file=env,
                   prod_universe_written=pfile.exists(),
                   prod_universe_n=(len(json.loads(pfile.read_text())["KR"]) if pfile.exists() else 0),
                   ar_env_restored=("AR_UNIVERSE_FILE" not in pc.os.environ))
    except Exception as exc:
        out.update(ok=False, error=f"{type(exc).__name__}: {exc}", errno=getattr(exc, "errno", None))
    pc.GR.rotate = real_rotate
    pc.AR.set_universe = real_set
    print(json.dumps(out, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
