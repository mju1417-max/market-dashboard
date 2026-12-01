#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 P1-B 시험: 세대별 원자 저장 + SIGKILL 장애주입 + 불완전 세대 자동복구.

실행: python3 research/.p71_fixes/test_p1b_state_atomic.py
산출: research/.p71_fixes/logs/p1b_state_atomic.json
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402
import p70_track_b_state as S       # noqa: E402

MK = "ZZP71TEST"
D = S._dir(MK)
CHILD = ROOT / ".p71_fixes" / "child_save_state.py"


def make_st(gen_value: float, S_=12, B=40, last_data_bin=None):
    rng = np.random.default_rng(int(gen_value * 1000))
    st = {"meta": {"market": MK, "b0": 5_981_000, "B": B,
                   "symbols": [f"SYM{i:02d}" for i in range(S_)], "n_symbols": S_,
                   "last_data_bin": int(last_data_bin if last_data_bin is not None else B - 3),
                   "n_backfills": int(gen_value)}}
    for k in S.STATE_KEYS:
        st[k] = np.full((S_, B), gen_value, np.float32) + rng.random((S_, B), np.float32) * 1e-3
    return st


def gen_values(st):
    """세대 값(전 배열 동일 상수부) — 세대 혼합 검출용."""
    return {k: float(np.round(np.median(st[k]), 3)) for k in S.STATE_KEYS}


def clean():
    if D.exists():
        shutil.rmtree(D)


def run_child(stage, after=None):
    cmd = [sys.executable, str(CHILD), MK, stage, str(after if after is not None else -1)]
    p = subprocess.run(cmd, capture_output=True, text=True)
    return {"rc": p.returncode, "signal": (-p.returncode if p.returncode < 0 else None),
            "stderr": p.stderr[-400:]}


def main():
    clean()
    out = {"at": C.now_kst(), "cases": [], "fault_injection": [], "children": []}

    def case(cid, name, ok, detail):
        out["cases"].append({"id": cid, "name": name, "pass": bool(ok), "detail": detail})
        print(("[PASS] " if ok else "[FAIL] ") + cid + " " + name + " — " + str(detail)[:300], flush=True)

    # ── B1 최초 저장·세대 공개
    r1 = S.save_state(MK, make_st(1.0))
    v = S.verify_generation(MK)
    man = S._read_manifest(MK)
    case("B1", "세대 저장·매니페스트 원자 교체·SHA/형상/봉컷오프 기록",
         v["ok"] and man["generation"] == r1["generation"] and len(man["arrays"]) == 6
         and man["bar_cutoff"]["b0"] == 5_981_000,
         {"gen": r1["generation"], "arms": list(v.get("arrays", {})), "cutoff": man["bar_cutoff"]})

    # ── B2 두 번째 세대 → 로드가 최신 세대
    r2 = S.save_state(MK, make_st(2.0))
    st = S.load_state(MK)
    case("B2", "두 번째 세대 저장 후 로드 = 최신 세대(값 일치)",
         st["meta"].get("_generation") == r2["generation"]
         and abs(float(np.median(st["c"])) - 2.0) < 0.01,
         {"loaded": st["meta"].get("_generation"), "c_median": float(np.median(st["c"]))})

    gen2_sha = {k: v["sha256"] for k, v in (S._read_manifest(MK)["arrays"]).items()}

    # ── B3~B6 SIGKILL 장애주입: 배열 쓰기 도중
    for after in (1, 3, 6):
        rr = run_child("array", after)
        st = S.load_state(MK)
        cut = {k: abs(float(np.median(st[k])) - 2.0) < 0.01 for k in S.STATE_KEYS}
        left = [p.name for p in D.iterdir() if p.name.startswith(".building-")]
        ok = (rr["signal"] == signal.SIGKILL and st["meta"].get("_generation") == r2["generation"]
              and all(cut.values()))
        out["children"].append({"stage": "array", "after": after, **rr})
        newer = [g for g in S._list_gens(D) if int(g.split("-")[0]) >= int(r2["generation"].split("-")[0])
                 and g != r2["generation"]]
        out["fault_injection"].append({"stage": f"array:{after}", "ok": ok,
                                       "loaded": st["meta"].get("_generation"),
                                       "building_leftover": left})
        case(f"B{3 + (1, 3, 6).index(after)}", f"SIGKILL(배열 {after}개 기록 후) → 이전 정상 세대 유지·혼합 0",
             ok, {"loaded": st["meta"].get("_generation"), "expected": r2["generation"],
                  "building_leftover": left, "newer_generation_promoted": newer})

    # ── B7 SIGKILL: 세대 공개 직후(매니페스트 교체 전)
    rr = run_child("rename")
    st = S.load_state(MK)
    gens = S._list_gens(D)
    ok = (rr["signal"] == signal.SIGKILL and st["meta"].get("_generation") == r2["generation"]
          and abs(float(np.median(st["c"])) - 2.0) < 0.01)
    out["children"].append({"stage": "rename", **rr})
    out["fault_injection"].append({"stage": "rename", "ok": ok, "gens": gens,
                                   "loaded": st["meta"].get("_generation")})
    case("B7", "SIGKILL(세대 rename 직후·매니페스트 교체 전) → 구 세대 일관 로드(혼합 0)", ok,
         {"loaded": st["meta"].get("_generation"), "gens": gens[:4]})

    # ── B8 SIGKILL: 매니페스트 교체 직후 → 새 세대 완전 로드
    rr = run_child("manifest")
    st = S.load_state(MK)
    ok = (rr["signal"] == signal.SIGKILL and abs(float(np.median(st["c"])) - 4.0) < 0.01
          and S.verify_generation(MK)["ok"])
    out["children"].append({"stage": "manifest", **rr})
    out["fault_injection"].append({"stage": "manifest", "ok": ok, "loaded": st["meta"].get("_generation")})
    case("B8", "SIGKILL(매니페스트 교체 직후) → 새 세대 완전·검증 통과", ok,
         {"loaded": st["meta"].get("_generation"), "c_median": float(np.median(st["c"]))})

    # ── B9 불완전 세대 발견 → 이전 정상 세대 자동복구 + 매니페스트 복구 기록
    man = S._read_manifest(MK)
    cur = man["generation"]
    prev = man.get("previous")
    # 최신 세대 배열 하나를 훼손(부분 쓰기·디스크 오류 재현)
    victim = D / f"gen-{cur}" / "h.npy"
    victim.write_bytes(victim.read_bytes()[:50])
    st = S.load_state(MK)
    man2 = S._read_manifest(MK)
    rec = st["meta"].get("_recovered") or {}
    ok = (st["meta"].get("_generation") not in (None, cur) and man2["generation"] == st["meta"].get("_generation")
          and rec.get("from") == cur and abs(float(np.median(st["c"])) - 4.0) < 0.01
          and S.verify_generation(MK)["ok"])
    out["fault_injection"].append({"stage": "corrupt_newest", "ok": ok, "victim": str(victim),
                                   "manifest_previous": prev,
                                   "loaded": st["meta"].get("_generation"), "recovered": rec})
    case("B9", "불완전/훼손 세대 감지 → 이전 정상 세대 자동복구·매니페스트 복구기록", ok,
         {"corrupted": cur, "loaded": st["meta"].get("_generation"), "recovered": rec})

    # ── B10 반복 장애주입(8회): 매 회 일관 세대 로드
    all_ok = True
    seq = []
    for i in range(8):
        stage = ["array", "rename", "manifest"][i % 3]
        rr = run_child(stage, (i % 6) + 1)
        st = S.load_state(MK)
        vals = {k: float(np.median(st[k])) for k in S.STATE_KEYS}
        same = len({round(v, 2) for v in vals.values()}) == 1
        vg = S.verify_generation(MK)
        all_ok = all_ok and rr["signal"] == signal.SIGKILL and same and vg["ok"]
        seq.append({"i": i, "stage": stage, "signal": rr["signal"], "loaded": st["meta"].get("_generation"),
                    "consistent": same, "verify_ok": vg["ok"]})
    out["fault_injection"].append({"stage": "repeat", "ok": all_ok, "runs": seq})
    case("B10", "장애주입 8회 반복 — 매회 단일 세대 일관 로드·검증 통과(혼합 0)", all_ok, seq[:4])

    # ── B11 이전 레이아웃(제70차) 호환: 세대 저장 이관 전 캐시도 로드
    clean()
    D.mkdir(parents=True, exist_ok=True)
    legacy = make_st(7.0)
    for k in S.STATE_KEYS:
        np.save(D / f"{k}.npy", legacy[k])
    C.jsave(S.state_meta_path(MK), legacy["meta"])
    st = S.load_state(MK)
    ok = st is not None and st["meta"].get("_legacy_layout") and abs(float(np.median(st["c"])) - 7.0) < 0.01
    case("B11", "제70차 레이아웃(meta.json+npy) 호환 로드", ok,
         {"legacy": bool(st and st["meta"].get("_legacy_layout"))})

    # ── B12 실제 3시장 캐시 무결성(운영 캐시 읽기 전용 검사)
    live = {}
    for mk in C.MARKETS:
        v = S.verify_generation(mk)
        if v.get("ok"):
            live[mk] = {"gen": v["generation"], "B": v["bar_cutoff"]["B"], "arrays": len(v["arrays"])}
        else:
            st = S.load_state(mk)
            live[mk] = {"legacy_layout": bool(st and st["meta"].get("_legacy_layout")),
                        "shape": (list(st["c"].shape) if st else None)}
    case("B12", "실제 3시장 상태 캐시 로드·형상 확인(읽기 전용)", all(v.get("shape") or v.get("B") for v in live.values()),
         live)
    clean()

    n_pass = sum(1 for c in out["cases"] if c["pass"])
    out.update({"n_pass": n_pass, "n": len(out["cases"])})
    p = ROOT / ".p71_fixes" / "logs" / "p1b_state_atomic.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"\nP1-B {n_pass}/{len(out['cases'])} PASS → {p}")
    return 0 if n_pass == len(out["cases"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
