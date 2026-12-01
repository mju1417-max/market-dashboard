#!/usr/bin/env python3
"""pd_build.py 60봉 저가 버그 수리 단위 검증 (2026-11-19).

수리 내용: `build_segment`의 60봉 저가 창이 `chunk_max()`(창 최대)로 계산돼
`range_pos`·`dist_high60`이 오염되던 것을 `chunk_min()`(창 최소)으로 고쳤다.

검증
  1) 60봉 최저가 = 창 최소값(직접 계산과 일치)
  2) range_pos ∈ [0, 1] 이고 직접 계산과 같다
  3) dist_high60 = 종가/60봉 최고가 - 1 ≤ 0
  4) 수리 전 정의(chunk_max)와 실제로 다른 값이 나온다(= 버그가 있었다는 증거)
  5) chunk_min 자체가 numpy min과 일치한다

패널(.npz)은 재빌드하지 않는다 — 수리 전 패널은 range_pos(col10)만 오염된
상태로 남아 있고, 재빌드는 별도 작업이다. 이 테스트는 코드 경로만 검증한다.

사용: python3 research/.pd19/test_pd_build_fix.py
"""
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.pd19")
import pd_build as B  # noqa: E402


def synth(n=250, seed=7):
    rng = np.random.RandomState(seed)
    ts = np.arange(n, dtype=np.int64) * 60 + 1794700000
    c = 100.0 + np.cumsum(rng.normal(0, 0.15, n))
    c = np.maximum(c, 1.0)
    o = np.concatenate([[c[0]], c[:-1]])
    h = np.maximum(o, c) * (1.0 + np.abs(rng.normal(0, 0.002, n)))
    l = np.minimum(o, c) * (1.0 - np.abs(rng.normal(0, 0.004, n)))
    v = np.abs(rng.normal(100.0, 20.0, n)) + 1.0
    tv = c * v
    return ts, o, h, l, c, v, tv


def main():
    fails = []
    ts, o, h, l, c, v, tv = synth()
    r = B.build_segment("UP", ts, o, h, l, c, v, tv)
    if r is None:
        print("FAIL: build_segment returned None")
        return 1
    i = r["i"]

    # 1) 창 최저/최고 직접 계산
    minl = np.array([l[k - 59:k + 1].min() for k in i])
    maxh = np.array([h[k - 59:k + 1].max() for k in i])
    buggy = np.array([l[k - 59:k + 1].max() for k in i])   # 수리 전 정의

    # 2) range_pos = (c - minl) / (maxh - minl)
    want = (c[i] - minl) / np.maximum(maxh - minl, 1e-9)
    got = r["feats"][:, 10].astype(np.float64)
    if not np.allclose(got, want, atol=1e-5):
        fails.append("range_pos != (close-min_low60)/(max_high60-min_low60) "
                     "(max diff %.6f)" % np.nanmax(np.abs(got - want)))
    if got.min() < -1e-6 or got.max() > 1.0 + 1e-6:
        fails.append("range_pos outside [0,1]: min=%.4f max=%.4f" % (got.min(), got.max()))

    # 3) dist_high60 ≤ 0
    dh = r["feats"][:, 11].astype(np.float64)
    want_dh = c[i] / np.maximum(maxh, 1e-12) - 1.0
    if not np.allclose(dh, want_dh, atol=1e-5):
        fails.append("dist_high60 != close/max_high60 - 1")
    if dh.max() > 1e-9:
        fails.append("dist_high60 above 0 (max %.6f)" % dh.max())

    # 4) 수리 전 정의와 실제로 달라야 한다 = 버그가 실재했다
    bug_pos = (c[i] - buggy) / np.maximum(maxh - buggy, 1e-9)
    if np.allclose(got, bug_pos, atol=1e-6):
        fails.append("fixed range_pos is identical to the chunk_max version; "
                     "synthetic data does not expose the bug")

    # 5) chunk_min == numpy min
    W = np.lib.stride_tricks.sliding_window_view(l, 60)
    idx = np.arange(0, len(W), 7)
    ref = W[idx].min(1)
    gotm = B.chunk_min(W, idx)
    if not np.array_equal(ref, gotm):
        fails.append("chunk_min != sliding window min")
    gotM = B.chunk_max(W, idx)
    if not np.array_equal(W[idx].max(1), gotM):
        fails.append("chunk_max changed")

    # 6) 수리 후 두 정의의 차이 크기(보고용)
    diff = float(np.nanmax(np.abs(got - bug_pos)))
    print({"ok": not fails, "fails": fails,
           "n_rows": int(len(i)),
           "range_pos_min": round(float(got.min()), 4),
           "range_pos_max": round(float(got.max()), 4),
           "max_abs_diff_vs_buggy": round(diff, 4)})
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
