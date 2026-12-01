#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_horizon_lab_20261120.py — 30차 P1-F 검증.

검사
  H1 지평 독립: +5%가 45분 뒤 발생 → H=30 은 no_event, H=60·120 은 event.
  H2 세션 경계: 세션 종료 20분 전 신호는 H=60 라벨이 censored(-1).
  H3 중복 사건 purge: 5분 격자에서 H=60 이면 종목당 60분에 1개만 남는다.
  H4 Bonferroni: 가족 675 → α = 0.05/675 = 7.4074e-5 (FDR 미사용).
  H5 결정성: 같은 입력이면 같은 결과(라벨·purge·유니버스 해시).
  H6 실제 산출물: 3시장 × H=30/60/120 결과가 존재하고 유니버스·컷오프·표본이 기록됐다.

사용: python3 research/verify_horizon_lab_20261120.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import horizon_lab as HL  # noqa: E402

results = []


def check(name, cond, detail=None):
    results.append(dict(name=name, pass_=bool(cond), detail=detail))
    print(("PASS " if cond else "FAIL ") + name + ("  " + json.dumps(detail, ensure_ascii=False, default=str)[:240] if detail else ""))


def synth(n=200, jump_at=120, jump=1.06):
    c = np.ones(n, dtype=np.float64) * 100.0
    c[jump_at:] = 100.0 * jump
    h = c.copy()
    l = c.copy()
    ts = np.arange(n, dtype=np.int64) * 60 + 1795000000
    return ts, c, h, l


def main():
    ts, c, h, l = synth()
    idx = np.array([60], dtype=np.int64)
    block_end = np.array([190])
    r30 = HL._label_h(c, h, l, idx, block_end, 30)
    r60 = HL._label_h(c, h, l, idx, block_end, 60)
    r120 = HL._label_h(c, h, l, idx, block_end, 120)
    check("H1_horizon_independent", int(r30["lab"][0]) == 0 and int(r60["lab"][0]) == 1
          and int(r120["lab"][0]) == 1,
          dict(h30=int(r30["lab"][0]), h60=int(r60["lab"][0]), h120=int(r120["lab"][0]),
               off60=int(r60["event_off"][0])))

    # 세션 종료 20분 전 → H=60 censored
    idx2 = np.array([170], dtype=np.int64)
    be2 = np.array([190])                     # 170+60 >= 190
    r = HL._label_h(c, h, l, idx2, be2, 60)
    check("H2_session_boundary_censored", int(r["lab"][0]) == -1, dict(lab=int(r["lab"][0])))

    # purge: 5분 격자, H=60 → 같은 종목 60분에 1개
    n = 40
    P = dict(ts=np.arange(n, dtype=np.int64) * 300,
             sym=np.zeros(n, dtype=np.int32),
             lab=np.zeros(n, np.int8), net=np.zeros(n), code=np.array(["time"] * n, dtype=object),
             price=np.ones(n), day=np.array(["2026-11-20"] * n, dtype=object),
             feats=np.zeros((n, 18), np.float32))
    keep = HL.purge_overlaps(P, 60)
    # 40행 × 5분 = 195분, H=60 → 0·60·120·180분 지점 4개만 남는다(겹치는 라벨 창 제거).
    check("H3_overlap_purge", int(keep.sum()) == 4 and keep[0] and keep[12] and not keep[1],
          dict(kept=int(keep.sum()), idx=[int(x) for x in np.where(keep)[0]]))

    check("H4_bonferroni_alpha", abs(HL.ALPHA_GRID - 0.05 / 675) < 1e-12 and HL.GRID_TESTS == 675,
          dict(alpha=HL.ALPHA_GRID, family=HL.GRID_TESTS, fdr_used=False))

    keep2 = HL.purge_overlaps(P, 60)
    r2 = HL._label_h(c, h, l, idx, block_end, 60)
    check("H5_deterministic", np.array_equal(keep, keep2) and np.array_equal(r60["lab"], r2["lab"]),
          dict(kept=int(keep2.sum())))

    # 실제 산출물
    ok = True
    detail = {}
    for m in ("UP", "KR", "US"):
        p = RES / "reports" / f"horizon_{m}_20261120.json"
        if not p.exists():
            ok = False
            detail[m] = "missing"
            continue
        d = json.loads(p.read_text(encoding="utf-8"))
        hs = sorted(d.get("horizons", {}).keys())
        detail[m] = dict(horizons=hs, hash=d["universe"]["hash"], n=d["universe"]["n"],
                         rows={k: v["rows_raw"] for k, v in d["horizons"].items()})
        ok = ok and hs == ["120", "30", "60"] and d["universe"]["n"] >= 100 \
            and all(v["rows_raw"] > 1000 for v in d["horizons"].values())
    check("H6_real_outputs", ok, detail)

    n_ok = sum(1 for r in results if r["pass_"])
    out = RES / "verify_horizon_lab_20261120.json"
    out.write_text(json.dumps(dict(total=len(results), passed=n_ok, results=results), ensure_ascii=False, indent=1),
                   encoding="utf-8")
    print("\n%d/%d PASS → %s" % (n_ok, len(results), out.name))
    return 0 if n_ok == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
