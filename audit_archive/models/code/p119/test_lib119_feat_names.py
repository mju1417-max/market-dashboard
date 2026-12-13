#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""lib119.FEATS 이름↔식 대조 단위테스트 (2026-12-13 수리 검증 · 네트워크 0).

검사
 1) `FEATS` 는 34개·중복 없음(NF/FI 가 열 위치를 그대로 가리킨다).
 2) 열 31 = 지수/360봉 평균 − 1 = `FI["idx_ma60"]` (독립 재계산과 일치, float32 오차 ≤ 1e-6)
 3) 열 32 = 지수/480봉 고점 − 1 = `FI["idx_dd20"]` (독립 재계산과 일치)
 4) 수리 전 열 번호 보존: `LEGACY_FI["idx_dd20"] == 31` 이고 그 열 값 == idx_ma60 식
    → P119 성적표(US_INDEXDD_PULL 등)의 재현이 바뀌지 않는다.
 5) 이름으로 실행한 규칙 마스크가 값으로 만든 마스크와 같다(final.frozen=True 경로 포함).

사용: python3 research/.p119/test_lib119_feat_names.py   (종료 0 = 통과)
"""
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lib119 as L          # noqa: E402
import final as FIN        # noqa: E402


def rmean_full(a, n):
    a = np.asarray(a, float)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(a)])
    out[n - 1:] = (cs[n:] - cs[:-n]) / float(n)
    return out


def main():
    res = []
    # 1) 이름표 무결성
    res.append(("FEATS 34개 · 중복 없음",
                L.NF == 34 and len(set(L.FEATS)) == 34 and L.NF == len(L.FEATS)))

    con = LDB = None
    import sqlite3
    con = sqlite3.connect(f"file:{L.DB}?mode=ro", uri=True)
    idx = L.index_map(con, "KR")
    syms = ["005930.KS", "000660.KS", "035420.KS"]
    d = L.load("KR", "1h", con, symbols=syms)
    F, _day = L.compute(d, idx)
    con.close()

    ik = np.array(sorted(idx), np.int64)
    iv = np.array([idx[k] for k in ik], float)

    worst_ma = worst_dd = 0.0
    n_ma = n_dd = 0
    for si in np.unique(d["sym"]):
        m = np.flatnonzero(d["sym"] == si)
        tt = d["ts"][m[0]:m[-1] + 1]
        pos = np.searchsorted(ik, tt, side="right") - 1
        ic = np.where(pos >= 0, iv[np.maximum(pos, 0)], np.nan)
        icf = ic.copy()
        last = np.nan
        for k in range(len(icf)):
            if np.isnan(icf[k]):
                icf[k] = last
            else:
                last = icf[k]
        with np.errstate(divide="ignore", invalid="ignore"):
            want_ma = icf / rmean_full(icf, 360) - 1
            rmax480 = np.full(len(icf), np.nan)
            if len(icf) >= 480:
                rmax480[479:] = np.max(np.lib.stride_tricks.sliding_window_view(icf, 480), axis=1)
            want_dd = icf / rmax480 - 1
        got_ma = F[m[0]:m[-1] + 1, L.FI["idx_ma60"]].astype(float)
        got_dd = F[m[0]:m[-1] + 1, L.FI["idx_dd20"]].astype(float)
        okm = np.isfinite(want_ma) & np.isfinite(got_ma)
        okd = np.isfinite(want_dd) & np.isfinite(got_dd)
        n_ma += int(okm.sum()); n_dd += int(okd.sum())
        if okm.any():
            worst_ma = max(worst_ma, float(np.max(np.abs(got_ma[okm] - want_ma[okm]))))
        if okd.any():
            worst_dd = max(worst_dd, float(np.max(np.abs(got_dd[okd] - want_dd[okd]))))

    # 2) 31번 = idx_ma60
    res.append(("FEATS[31] == 'idx_ma60' · FI['idx_ma60'] == 31", L.FEATS[31] == "idx_ma60" and L.FI["idx_ma60"] == 31))
    res.append(("열 31 값 == 지수/360봉 평균 − 1 (오차 %.1e, %d행)" % (worst_ma, n_ma),
                n_ma > 1000 and worst_ma <= 1e-6))
    # 3) 32번 = idx_dd20
    res.append(("FEATS[32] == 'idx_dd20' · FI['idx_dd20'] == 32", L.FEATS[32] == "idx_dd20" and L.FI["idx_dd20"] == 32))
    res.append(("열 32 값 == 지수/480봉 고점 − 1 (오차 %.1e, %d행)" % (worst_dd, n_dd),
                n_dd > 1000 and worst_dd <= 1e-6))
    # 4) 수리 전 열 보존
    leg = L.fi("idx_dd20", frozen=True)
    res.append(("LEGACY_FI['idx_dd20'] == 31 (수리 전 열 번호)", leg == 31))
    same = np.array_equal(np.nan_to_num(F[:, leg], nan=-9.0),
                          np.nan_to_num(F[:, L.FI["idx_ma60"]], nan=-9.0))
    res.append(("수리 전 idx_dd20 열 == idx_ma60 식 열 (성적표 재현 보존)", same))
    res.append(("fi(frozen=False) 로 보면 새 의미 = 열 32", L.fi("idx_dd20") == 32))

    # 5) 이름 → 마스크 경로가 값 → 마스크 경로와 같다
    name_mask = FIN.mask_label(F, "idx_ma60<=0.0")
    val_mask = F[:, 31] <= 0.0
    res.append(("final.mask_label('idx_ma60') == 열 31 비교 마스크",
                np.array_equal(np.nan_to_num(name_mask, nan=False), np.nan_to_num(val_mask, nan=False) | False)
                or np.array_equal(name_mask, np.isfinite(F[:, 31]) & (F[:, 31] <= 0.0))))
    frozen_mask = FIN.mask_label(F, "idx_dd20<=-0.05")
    res.append(("final.mask_label('idx_dd20') 는 frozen 기본값에서 열 31 을 읽는다(수리 전 기록 재현)",
                np.array_equal(frozen_mask, np.isfinite(F[:, 31]) & (F[:, 31] <= -0.05))))
    new_mask = FIN.mask_label(F, "idx_dd20<=-0.05", frozen=False)
    res.append(("frozen=False 면 idx_dd20 은 새 의미(열 32)",
                np.array_equal(new_mask, np.isfinite(F[:, 32]) & (F[:, 32] <= -0.05))))

    ok = True
    for name, v in res:
        print(("PASS " if v else "FAIL ") + name)
        ok = ok and bool(v)
    print("\n종합", "PASS" if ok else "FAIL")
    return 0 if ok else 3


if __name__ == "__main__":
    sys.exit(main())
