#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_39th.py — 39차 연구 산출물 자체검증(무과금, 3~10초). PASS/FAIL 로그."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))

import panel39_common as pc                      # noqa: E402
import online_evaluator as OE                   # noqa: E402
from market_adapters import ADAPTERS            # noqa: E402

fails = []


def check(name: str, cond: bool, detail=""):
    print(("PASS " if cond else "FAIL ") + name + (f" | {detail}" if detail else ""))
    if not cond:
        fails.append(name)


def main() -> int:
    ev = json.loads((RES / "evaluation_summaries/event_dataset_39th_20261121.json").read_text())
    lift = json.loads((RES / "evaluation_summaries/n1_n9_lift_study_20261121.json").read_text())
    e2e = json.loads((RES / "evaluation_summaries/failure_to_nextgen_e2e_20261121.json").read_text())
    gp = json.loads((RES / "evaluation_summaries/level3_expr_gp_20261121.json").read_text())

    # 1) 사건 재현: 38차와 동일 2,741
    tot = sum(ev["markets"][m]["scan"]["event_count"] for m in ("UP", "KR", "US"))
    check("사건 수 재현(2,741)", tot == 2741, f"{tot}")
    check("사건 60봉 이력(601)", sum(ev["markets"][m]["panel_chain"]["s1_60bar"] for m in ("UP", "KR", "US")) == 601)
    check("패널 독립 클러스터(249)", sum(ev["markets"][m]["panel_chain"]["s4_panel_independent_clusters"]
                                      for m in ("UP", "KR", "US")) == 249)

    # 2) 비용 분해 일치
    c = ev["cost_kr"]["decomposition_pct"]
    check("KR 비용 0.41 분해", abs(c["commission_roundtrip_pct"] + c["tax_pct"] + c["slippage_assumed_pct"]
                                   - 0.41) < 1e-9, str(c))

    # 3) 미래정보 누락 검사: 행 i 특징을 i까지만 잘라 다시 계산해 동일한지(샘플 8행/시장)
    for mk in ("UP", "KR", "US"):
        P = pc.load_or_build(mk)
        ok_rows = []
        rng = np.random.default_rng(7)
        cand = np.where((P["split"] == 1) & (~P["censored"]))[0]
        picks = rng.choice(cand, size=min(8, len(cand)), replace=False)
        syms = sorted({str(P["sym_names"][int(P["sym"][i])]) for i in picks})
        bars = ADAPTERS[mk]().load_bars(syms, pc.FRAME[mk]["days"])
        for i in picks:
            sym = str(P["sym_names"][int(P["sym"][i])])
            a = bars.get(sym)
            if a is None:
                continue
            j = int(np.searchsorted(a["ts"], P["ts"][i]))
            if j < 60 or a["ts"][j] != P["ts"][i]:
                continue
            full, _ = OE.compute_feats(mk, a["ts"], a["o"], a["h"], a["l"], a["c"], a["v"], a["tv"],
                                       np.array([j]))
            trunc = {k: a[k][: j + 1] for k in ("ts", "o", "h", "l", "c", "v", "tv")}
            part, _ = OE.compute_feats(mk, trunc["ts"], trunc["o"], trunc["h"], trunc["l"], trunc["c"],
                                       trunc["v"], trunc["tv"], np.array([j]))
            ok_rows.append(bool(np.allclose(full, part, equal_nan=True, atol=1e-5)))
        check(f"{mk} 특징 미래정보 없음(절단 재계산)", bool(ok_rows) and all(ok_rows), f"n={len(ok_rows)}")

    # 4) 라벨 정의·기저율
    for mk in ("UP", "KR", "US"):
        P = pc.load_or_build(mk)
        base = float(P["lab"][(~P["censored"]) & (P["split"] > 0)].mean())
        check(f"{mk} 임박라벨 기저율 0<{base:.4f}<0.05", 0 < base < 0.05)
        check(f"{mk} 라벨-케이스 lead 1~15분",
              bool(np.all((P["lead_min"][P["lab"] == 1] >= 1) & (P["lead_min"][P["lab"] == 1] <= 15))))

    # 5) 리포트 JSON 필수 키
    need = ["H1_거래대금선행_가격지연", "H2_변동성압축_거래활성", "H3_매수압력누적_CLV", "P1_Pickle_얇은호가_스퀴즈"]
    for mk in ("UP", "KR", "US"):
        keys = list(lift["markets"][mk]["hypotheses"].keys())
        check(f"{mk} H1~H3·P1 계산", all(k in keys for k in need), str(keys))
    check("E2E F01~F12 분류기", len([k for k in e2e["A_classifier"] if k.startswith("F")]) == 12)
    check("E2E 원장 단계 기록", len(e2e["ledger"]) >= 6)
    check("Level3 GP 문법조건(depth<=3·nodes<=7·개체 50~100·3~5세대)",
          gp["grammar"]["max_depth"] <= 3 and gp["grammar"]["max_nodes"] <= 7
          and 50 <= gp["grammar"]["pop"] <= 100 and 3 <= gp["grammar"]["generations"] <= 5,
          str({k: gp["grammar"][k] for k in ("max_depth", "max_nodes", "pop", "generations")}))
    for mk in ("UP", "KR", "US"):
        g = gp["markets"][mk]
        check(f"{mk} GP OOS는 상위후보만", len(g["results"]) <= 10 and g["val_alpha"] > 0,
              f"unique={g['generated_unique']} novel={g['novel_submitted_val']}")

    print("\nRESULT:", "ALL PASS" if not fails else f"{len(fails)} FAIL -> {fails}")
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
