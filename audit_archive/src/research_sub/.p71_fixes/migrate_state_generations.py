#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 P1-B 이관 — 제70차 레이아웃(state/<mk>/*.npy) → 세대별 원자 저장(gen-*/manifest.json).

값은 그대로 두고 저장 형식만 바꾼다. 이관 전/후 배열 SHA-256을 비교해 '내용 불변'을 실증한다.

실행: python3 research/.p71_fixes/migrate_state_generations.py
산출: research/.p71_fixes/logs/state_migration.json
"""
import json
import sys
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402
import p70_track_b_state as S       # noqa: E402


def main():
    out = {"at": C.now_kst(), "by_market": {}}
    for mk in C.MARKETS:
        st = S.load_state(mk)                       # 이관 전(레거시 또는 기존 세대)
        if st is None:
            out["by_market"][mk] = {"ok": False, "reason": "no_state"}
            continue
        before = {k: {"shape": list(st[k].shape), "dtype": str(st[k].dtype),
                      "sha256": S._sha256_bytes(np.ascontiguousarray(st[k]).tobytes())} for k in S.STATE_KEYS}
        legacy = bool(st["meta"].get("_legacy_layout"))
        res = S.save_state(mk, st)                  # 새 세대 저장(값 불변)
        v = S.verify_generation(mk)
        after_st = S.load_state(mk)
        after = {k: {"shape": list(after_st[k].shape), "dtype": str(after_st[k].dtype),
                     "sha256": S._sha256_bytes(np.ascontiguousarray(after_st[k]).tobytes())}
                 for k in S.STATE_KEYS}
        same = all(before[k]["sha256"] == after[k]["sha256"] for k in S.STATE_KEYS)
        out["by_market"][mk] = {"ok": bool(v["ok"] and same), "was_legacy_layout": legacy,
                                "generation": res["generation"], "arrays": len(v.get("arrays", {})),
                                "bar_cutoff": v.get("bar_cutoff"),
                                "array_sha256_unchanged": same,
                                "sha_before": {k: before[k]["sha256"][:16] for k in S.STATE_KEYS},
                                "sha_after": {k: after[k]["sha256"][:16] for k in S.STATE_KEYS},
                                "shape": before["c"]["shape"]}
        print(f"[{mk}] legacy={legacy} gen={res['generation']} verify={v['ok']} same={same} "
              f"shape={before['c']['shape']}", flush=True)
    p = ROOT / ".p71_fixes" / "logs" / "state_migration.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    ok = all(v.get("ok") for v in out["by_market"].values())
    print(f"\nstate migration {'OK' if ok else 'FAILED'} → {p}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
