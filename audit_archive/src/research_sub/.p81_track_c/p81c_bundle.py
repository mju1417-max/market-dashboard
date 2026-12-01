#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙C — 백데이터 번들. 산출: research/evaluation_summaries/gpt_81st_track_c_20261124.json"""
from __future__ import annotations

import hashlib
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p81c_common as M  # noqa: E402

OUT = "<WORKSPACE>/research/evaluation_summaries/gpt_81st_track_c_20261124.json"


def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()[:16]


def main():
    markets = {}
    for m in ("UP", "KR", "US"):
        ev = json.load(open(f"{M.OUT}/eval_{m}.json"))
        st = json.load(open(f"{M.OUT}/stability_{m}.json"))
        markets[m] = dict(period=ev["period"], folds=ev["folds"],
                          events_full=ev["events"], events_test=ev["events_test"],
                          n_by_family=ev["n_by_family"], model_train=ev["model_train"],
                          formulas=ev["formulas"], sensitivity=ev["sensitivity"],
                          exits=ev["exits"], entry_vs_exit=ev["entry_vs_exit"],
                          h1_timing=ev["h1_timing"], fill_reasons_test=ev["fill_reasons_test"],
                          stability=st["folds"])
    bundle = dict(
        track="p81_track_c", title="제81차 트랙C — 3대 가설·알림후체결수익·Shadow 후보",
        created_kst="2026-11-24",
        cutoff_ts=M.CUTOFF,
        scope=json.load(open(f"{M.OUT}/scope2.json")),
        protocol={m: json.load(open(f"{M.OUT}/protocol_{m}.json")) for m in ("UP", "KR", "US")},
        markets=markets,
        baseline_preserved=dict(
            GEN3={"note": "기존 B_GEN3 후보·C_new 진입·TP2/SL1.5/120", "formula_key": "EXIST",
                  "up_cap10_net_per_alert": -0.22},
            P1_P5={"note": "P1~P5 병합(EXIST)", "up_cap10_net_per_alert": -0.22},
            REL30={"note": "제80차 REL30(rel30>=0.5 & rng_15>=0.8)", "up_cap10": -0.1213,
                   "kr_cap10": -0.0677, "us_cap10": -0.056},
            REL30_FILTER={"note": "REL30+저상승확률<0.5 결합", "up_cap10": -0.1222,
                          "kr_cap10": -0.0671, "us_cap10": 0.0125},
            historical_reevaluation=True,
            note="UP 08-24~10-31 구간과 11-01~11-22 구간은 이전 라운드에서 규칙 개발·평가에 이미 사용됐다. 이번 수치는 새 OOS가 아니라 동일 창에서의 역사적 재평가다.",
        ),
        verification=dict(path="<WORKSPACE>/research/test_results/verify_p81_track_c_20261124.json",
                          summary=json.load(open(
                              "<WORKSPACE>/research/test_results/verify_p81_track_c_20261124.json"))["result"],
                          n_tests=json.load(open(
                              "<WORKSPACE>/research/test_results/verify_p81_track_c_20261124.json"))["n_tests"]),
        artifacts=dict(
            report="<WORKSPACE>/research/reports/gpt_81st_track_c_20261124.md",
            scan_meta={m: json.load(open(f"{M.OUT}/scan_{m}_s0.meta.json")) for m in ("UP", "KR", "US")},
            code_sha256_16={os.path.basename(f): sha(f) for f in sorted(
                p for p in __import__("glob").glob(f"{M.BASE}/p81c_*.py"))},
            cand_rows={m: int(sum(
                __import__("polars").read_parquet(q).height
                for q in sorted(__import__("glob").glob(f"{M.OUT}/cand_{m}_s0_*.parquet"))))
                for m in ("UP", "KR", "US")},
        ),
        reproduction=[
            "cd <WORKSPACE>/research/.p81_track_c",
            "python3 p81c_protocol.py            # 사전 고정 프로토콜",
            "python3 p81c_scan.py UP|KR|US       # 후보·사건 스캔(각 1~2분)",
            "python3 p81c_eval.py UP|KR|US       # 공정비교·민감도·기대순익·청산변형",
            "python3 p81c_stability.py UP F1|F2|F3 (KR·US F1)",
            "python3 p81c_scope.py              # 범위·결측",
            "python3 p81c_verify.py             # 독립검증 20항",
        ],
        boundaries=dict(read_only=True, collectors_untouched=True, telegram_sent=False,
                        scheduled_actions_modified=0, real_trades=0,
                        writes_only_under="<WORKSPACE>/research/.p81_track_c/"),
    )
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(bundle, open(OUT, "w"), ensure_ascii=False, indent=1, default=str)
    print("wrote", OUT, round(os.path.getsize(OUT) / 1024, 1), "KB")


if __name__ == "__main__":
    main()
