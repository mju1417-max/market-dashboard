#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/repro_package/test_repro_verify.py — 독립 재현 검증기 회귀 테스트.

보장
  · 같은 시드로 두 번 계산하면 **완전히 같은 값**(결정성)
  · 저장된 `expected_outputs.json` 과 다시 계산한 값이 일치(허용 rtol 1e-6)
  · 게이트 통계가 정의대로 동작(평균·CI 하한·상위5일 제외·3블록 모두 > 0 일 때만 PASS)
  · 수식 파서가 지원 문법을 정확히 해석하고, 잘못된 식은 예외로 거부
  · 안전 나눗셈이 부호를 보존(gp_symbolic 과 동일)
  · 외부 의존성 없음(네트워크·DB 모듈 import 없음)

실행
  python3 research/repro_package/test_repro_verify.py
  python3 -m unittest discover -s research/repro_package -p "test_*.py"
"""
from __future__ import annotations

import json
import os
import sys
import unittest

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import repro_verify as R  # noqa: E402


class DeterminismTest(unittest.TestCase):
    def test_same_seed_same_numbers(self):
        a = R.run_all()
        b = R.run_all()
        self.assertEqual(json.dumps(a, sort_keys=True), json.dumps(b, sort_keys=True))

    def test_synthetic_is_seeded(self):
        a = R.synth_bars(seed=7)
        b = R.synth_bars(seed=7)
        c = R.synth_bars(seed=8)
        self.assertTrue(np.allclose(a["c"], b["c"]))
        self.assertFalse(np.allclose(a["c"], c["c"]))

    def test_expected_outputs_match(self):
        with open(R.EXPECTED, encoding="utf-8") as f:
            exp = json.load(f)
        out = R.run_all()
        diffs = R.compare({k: v for k, v in exp.items() if k != "not_reproduced"}, out)
        self.assertEqual(diffs, [], "재현 불일치: %s" % diffs[:5])

    def test_module_has_no_external_io(self):
        with open(os.path.join(HERE, "repro_verify.py"), encoding="utf-8") as f:
            src = f.read()
        for bad in ("import sqlite3", "import urllib", "import requests", "import socket",
                    "import pandas", "import sklearn"):
            self.assertNotIn(bad, src, "%s 가 있으면 독립 재현이 아니다" % bad)


class FeatureTest(unittest.TestCase):
    def test_feature_matrix_finite(self):
        d = R.synth_bars(seed=R.SEED, n_sym=3, n_bars=400)
        F = R.compute_features(d)
        self.assertEqual(F.shape, (len(d["c"]), len(R.FEATS)))
        self.assertGreater(float(np.isfinite(F).mean()), 0.5)

    def test_forward_labels_bounds(self):
        d = R.synth_bars(seed=R.SEED, n_sym=3, n_bars=400)
        fw = R.forward(d)
        mfe = fw["mfe"][:, -1]
        mae = fw["mae"][:, -1]
        m = np.isfinite(mfe) & np.isfinite(mae)
        self.assertTrue((mfe[m] >= mae[m]).all(), "MFE 는 MAE 이상이어야 한다")

    def test_split_has_embargo(self):
        d = R.synth_bars(seed=R.SEED, n_sym=2, n_bars=400)
        sp = R.split_hourly(d["ts"])
        self.assertFalse((sp["dev"] & sp["oos"]).any())
        gap = d["ts"][sp["oos"]].min() - d["ts"][sp["dev"]].max()
        self.assertGreaterEqual(gap, 72 * 3600 - 3600)

    def test_walk_forward_blocks_have_no_leakage(self):
        d = R.synth_bars(seed=R.SEED, n_sym=4, n_bars=900)
        blocks = R.wf_blocks(d["ts"])
        self.assertGreaterEqual(len(blocks), 2)
        for b in blocks:
            # 학습행의 마지막 시각은 블록 시작 − 72시간보다 앞서야 한다(미래참조 0)
            self.assertLess(int(d["ts"][b["train"]].max()), b["start"] - 72 * 3600 + 1)

    def test_walk_forward_eval_runs(self):
        d = R.synth_bars(seed=R.SEED, n_sym=6, n_bars=900)
        F = R.compute_features(d)
        fw = R.forward(d)
        st = R.evaluate_expr_wf(F, d, fw, R.EXPR_A, 2)
        self.assertEqual(st["state"], "measured")
        self.assertEqual(st["p_select"], 2)
        self.assertGreater(st["n"], 0)
        self.assertEqual(len(st["wf_block_means"]), 4)

    def test_standardize_clip(self):
        d = R.synth_bars(seed=R.SEED, n_sym=2, n_bars=400)
        F = R.compute_features(d)
        X = R.standardize(F, np.flatnonzero(np.ones(len(F), bool)), 0, len(F))
        self.assertLessEqual(float(np.nanmax(np.abs(X))), 8.0 + 1e-12)


class GateTest(unittest.TestCase):
    def test_gate_passes_on_uniform_positive(self):
        net = np.full(100, 0.006)
        days = np.repeat(np.arange(10), 10)
        st = R.gate_stats(net, days)
        self.assertTrue(st["gate_pass"], st)

    def test_gate_fails_on_negative_mean(self):
        net = np.full(100, -0.001)
        days = np.repeat(np.arange(10), 10)
        self.assertFalse(R.gate_stats(net, days)["gate_pass"])

    def test_gate_fails_when_one_block_negative(self):
        net = np.concatenate([np.full(70, 0.01), np.full(30, -0.05)])
        days = np.repeat(np.arange(10), 10)
        st = R.gate_stats(net, days)
        self.assertTrue(any(b < 0 for b in st["blocks"]))
        self.assertFalse(st["gate_pass"])

    def test_gate_fails_when_top5_days_carry_it(self):
        net = np.full(100, -0.002)
        days = np.repeat(np.arange(10), 10)
        net[:10] = 0.5                      # 5일치(2일분)를 크게 올려도 '상위5일 제외'에서 걸러져야
        net[10:20] = 0.5
        st = R.gate_stats(net, days)
        self.assertLess(st["mean_ex_top5"], 0)
        self.assertFalse(st["gate_pass"])

    def test_select_top_orders_by_score(self):
        score = np.array([0.1, 0.9, 0.5, 0.7, 0.2])
        mask = np.ones(5, bool)
        sel = R.select_top(score, mask, 40, min_k=1)
        self.assertEqual(list(sel), [1, 3])


class ExprTest(unittest.TestCase):
    def test_parse_and_eval(self):
        cols = [np.array([1.0, 2.0]), np.array([3.0, 4.0])]
        tree = R.parse_expr("max(r1,(r3*2))") if "r3" in R.FI else None
        self.assertIsNotNone(tree)
        cols = [np.zeros(2) for _ in R.FEATS]
        cols[R.FI["r1"]] = np.array([1.0, 5.0])
        cols[R.FI["r3"]] = np.array([3.0, 1.0])
        out = np.asarray(R.ev(R.parse_expr("max(r1,(r3*2))"), cols), float)
        self.assertTrue(np.allclose(out, [6.0, 5.0]))

    def test_unary_minus_and_abs(self):
        cols = [np.zeros(2) for _ in R.FEATS]
        cols[R.FI["r1"]] = np.array([-3.0, 2.0])
        out = np.asarray(R.ev(R.parse_expr("abs((-r1))"), cols), float)
        self.assertTrue(np.allclose(out, [3.0, 2.0]))

    def test_sdiv_preserves_sign(self):
        out = R._sdiv(np.array([2.0]), np.array([-3.0]))[0]
        self.assertLess(out, 0)
        self.assertAlmostEqual(out, -2.0 / 3.001, places=9)

    def test_bad_expr_raises(self):
        with self.assertRaises(ValueError):
            R.parse_expr("max(r1,")
        with self.assertRaises(ValueError):
            R.parse_expr("unknown_var + 1")

    def test_universe_hash_recomputes(self):
        u = R.universe_check()
        self.assertEqual(u["state"], "measured")
        self.assertTrue(u["all_match"], u)
        for mk in ("UP", "KR", "US"):
            self.assertEqual(len(u[mk]["computed"]), 16)
            self.assertEqual(u[mk]["computed"], u[mk]["expected"])

    def test_known_defect_documented(self):
        out = R.run_all()
        ids = [d["id"] for d in out["known_defects"]]
        self.assertIn("P119-IDX-LABEL-SWAP", ids)
        self.assertTrue(os.path.exists(R.EXPECTED))


if __name__ == "__main__":
    unittest.main(verbosity=2)
