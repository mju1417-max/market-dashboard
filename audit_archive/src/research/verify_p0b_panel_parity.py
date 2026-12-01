#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""27차 P0-B 검증 — 트랙1 통합 리더(open_panel) vs 활성 표 직접 읽기(구 방식)의 1:1 동등성.

무엇을 증명하는가
  ① 트랙1 통합 리더(`sparse_shards.open_panel(readonly=True)` → `panel_view_all`)로 읽은 패널이
     프루닝 전 활성 표(`pg_panel`) 직접 읽기와 **행수·중복·일별 구성·내용 합계**가 같다.
  ② 그 패널을 쓰는 트랙2 두 스크립트(`failure_hypothesis.py` T3, `leading_accel.py` B)의
     결과 JSON 이 두 방식에서 **1:1 동일**하다.
  프루닝(`--archive --apply --keep-days 2`) 뒤에 같은 스크립트를 다시 돌리면 ②만 재확인한다
  (①은 활성 표가 줄어드는 것이 정상이므로 integrated 결과만 본다).

사용
  python3 research/verify_p0b_panel_parity.py --out research/p0b_panel_parity_20261120.json
"""
from __future__ import annotations

import argparse
import functools
import json
import sys
import time
from pathlib import Path

R = Path("<WORKSPACE>/research")
sys.path.insert(0, str(R))

import sparse_shards as SH  # noqa: E402

PANEL_SUMS = ("""
select count(*) as rows,
       count(distinct market || '@' || minute_ts || '@' || "window") as uniq_keys,
       count(distinct market) as markets,
       total(coalesce(observed_close, 0)) as s_close,
       total(coalesce(last_trade_price, 0)) as s_ltp,
       total(coalesce(turnover_5m, 0)) as s_to5,
       total(coalesce(turnover_60m, 0)) as s_to60,
       total(coalesce(is_no_trade, 0)) as s_notrade,
       total(coalesce(is_missing_fetch, 0)) as s_missing,
       total(coalesce(censored, 0)) as s_cens,
       total(coalesce(lab, 0)) as s_lab,
       total(coalesce(x_r5, 0)) as s_r5,
       total(coalesce(x_zvol, 0)) as s_zvol
from panel_view_all
""", """
select "window" as w, count(*) as n, total(coalesce(lab, 0)) as s_lab
from panel_view_all group by 1 order by 1
""")


def panel_stats() -> dict:
    c = SH.open_panel(readonly=True)
    try:
        cols = [d[0] for d in c.execute(PANEL_SUMS[0]).description]
        row = dict(zip(cols, c.execute(PANEL_SUMS[0]).fetchone()))
        per = {r[0]: dict(n=r[1], s_lab=r[2]) for r in c.execute(PANEL_SUMS[1])}
        return dict(total=row, per_window=per,
                    shards=len(SH.attached_shards(c)),
                    active_table=c.execute("select count(*) from main.pg_panel").fetchone()[0])
    finally:
        c.close()


def run_analyses(mode: str) -> dict:
    """mode=integrated → 통합 리더 그대로. mode=active → 활성 표만(샤드 미부착, 프루닝 전 원본)."""
    orig = SH.open_panel
    if mode == "active":
        SH.open_panel = functools.partial(orig, include_shards=False)
    try:
        import failure_hypothesis as FH
        import leading_accel as LA
        import importlib
        importlib.reload(FH)
        importlib.reload(LA)
        FH.SH.open_panel = SH.open_panel
        LA.SH.open_panel = SH.open_panel
        t0 = time.time()
        sparse = FH.analyse_sparse()
        sparse_val = FH.validate_sparse()
        sec_fh = round(time.time() - t0, 1)
        t0 = time.time()
        B = LA.run_B(LA.load_B_symbols())
        sec_la = round(time.time() - t0, 1)
        return dict(sec=dict(failure_hypothesis=sec_fh, leading_accel=sec_la),
                    failure_hypothesis=dict(T3_discovery=sparse, T3_validation=sparse_val),
                    leading_accel=dict(B=B))
    finally:
        SH.open_panel = orig


def canon(x):
    return json.loads(json.dumps(x, ensure_ascii=False, default=str))


def strip_keys(x, keys):
    """비교에서 빼는 키(실행시간·생성시각)를 재귀적으로 제거한다."""
    if isinstance(x, dict):
        return {k: strip_keys(v, keys) for k, v in x.items() if k not in keys}
    if isinstance(x, list):
        return [strip_keys(v, keys) for v in x]
    return x


def diff(a, b, path="$"):
    """결과 JSON 의 첫 차이를 찾는다(같으면 None)."""
    if type(a) is not type(b):
        return f"{path}: type {type(a).__name__} != {type(b).__name__}"
    if isinstance(a, dict):
        for k in sorted(set(a) | set(b)):
            if k not in a or k not in b:
                return f"{path}.{k}: only in one side"
            d = diff(a[k], b[k], f"{path}.{k}")
            if d:
                return d
        return None
    if isinstance(a, list):
        if len(a) != len(b):
            return f"{path}: len {len(a)} != {len(b)}"
        for i, (x, y) in enumerate(zip(a, b)):
            d = diff(x, y, f"{path}[{i}]")
            if d:
                return d
        return None
    if isinstance(a, float):
        return None if abs(a - b) <= max(1e-9, 1e-9 * abs(a)) else f"{path}: {a} != {b}"
    return None if a == b else f"{path}: {a!r} != {b!r}"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(R / "p0b_panel_parity_20261120.json"))
    ap.add_argument("--mode", choices=["both", "integrated"], default="both",
                    help="both=통합 vs 활성 비교(프루닝 전), integrated=통합 리더만(프루닝 후 재확인)")
    a = ap.parse_args()

    out = dict(script="verify_p0b_panel_parity", at=time.strftime("%Y-%m-%d %H:%M:%S"))
    out["panel_integrated"] = panel_stats()
    out["integrated"] = canon(run_analyses("integrated"))
    ok = True
    if a.mode == "both":
        out["panel_active_only"] = panel_stats_from_active()
        out["active"] = canon(run_analyses("active"))
        d_panel = diff(out["panel_active_only"], {
            k: v for k, v in out["panel_integrated"].items() if k in ("total", "per_window")})
        d_int = diff(out["active"], strip_keys(out["integrated"], {"sec", "generated_at", "at"}))
        out["compare"] = dict(panel_diff=d_panel, analysis_diff=d_int,
                              panel_equal=d_panel is None,
                              analysis_equal=d_int is None)
        ok = d_panel is None and d_int is None
    out["pass"] = ok
    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1))
    print(json.dumps(dict(out=a.out, pass_=ok,
                          panel_rows=out["panel_integrated"]["total"]["rows"],
                          shards=out["panel_integrated"]["shards"],
                          compare=out.get("compare")), ensure_ascii=False, default=str))
    return 0 if ok else 1


def panel_stats_from_active() -> dict:
    c = SH.open_panel(readonly=True, include_shards=False)
    try:
        cols = [d[0] for d in c.execute(PANEL_SUMS[0]).description]
        row = dict(zip(cols, c.execute(PANEL_SUMS[0]).fetchone()))
        per = {r[0]: dict(n=r[1], s_lab=r[2]) for r in c.execute(PANEL_SUMS[1])}
        return dict(total=row, per_window=per, shards=0,
                    active_table=c.execute("select count(*) from main.pg_panel").fetchone()[0])
    finally:
        c.close()


if __name__ == "__main__":
    sys.exit(main())
