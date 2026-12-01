#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""04시 보고 생성기의 `p110_c3_shadow_block` 경계 테스트 (P110 §5 연결 검증).

생성기를 import 해서 블록 함수만 직접 부른다(보고서 전체 재생성 없음).
파일 없음·깨진 JSON·빈 stats·정상 상태·이상 타입 5가지를 확인하고, 어떤 경우에도 예외가
밖으로 나오지 않고 1줄이 남는지 본다.

  python3 runner/test_report_block.py
"""
from __future__ import annotations

import importlib.util
import json
import os
import sys
import tempfile
from pathlib import Path

WS = Path("/workspace")
GEN = WS / "research" / "daily_report_generator.py"


def load_gen():
    spec = importlib.util.spec_from_file_location("drg", str(GEN))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main() -> int:
    g = load_gen()
    tmpdir = Path(tempfile.mkdtemp(prefix="p110c3_"))
    res = []

    def run(name, content, ctx=None):
        p = tmpdir / ("state_" + name + ".json")
        if content is not None:
            if isinstance(content, str):
                p.write_text(content, encoding="utf-8")
            else:
                p.write_text(json.dumps(content, ensure_ascii=False), encoding="utf-8")
        g.P110_C3_STATE = p
        try:
            blk = g.p110_c3_shadow_block(ctx or {})
            lines = blk.get("lines") or []
            data = blk.get("data") or {}
            ok = bool(lines) and isinstance(lines[0], str) and len(lines[0]) > 0
            res.append((name, ok, len(lines), data.get("status"), lines[0][:120]))
        except Exception as exc:                       # 예외가 새면 실패
            res.append((name, False, 0, "EXC", "%s:%s" % (type(exc).__name__, exc)))

    # 1) 파일 없음
    run("missing", None)
    # 2) 깨진 JSON
    run("broken", "{not json at all")
    # 3) 빈 객체
    run("empty", {})
    # 4) 정상 상태(합성 수치) — 수치가 실제로 실려야 한다
    good = dict(cand_id="85cf60c56503ed51", tier="전진검증 중 · 비거래",
                forward_at="2026-11-29 07:32:45", last_tick_at="2026-11-29 07:37:12",
                stats=dict(n_selected=13, n_closed=11, n_open=1, n_no_fill=1, n_days=3,
                           mean_net=0.0916, ci_lo=-1.2, ci_hi=1.4, win=0.5714, pf=1.066,
                           tp_hit_rate=0.571, worst5=[-6.121, -4.45], top3_excl_mean=-1.83,
                           mean_net_tp_missed=-0.9,
                           maturity=dict(state="미성숙", need="청산 100건 또는 14일")))
    run("normal", good)
    # 5) 이상 타입(stats 가 문자열·리스트)
    run("weird_stats", dict(cand_id=None, tier=None, stats="oops", last_status={"error": "x"}))
    run("null_stats", dict(stats=None, obs=[], cursor={}))

    bad = [r for r in res if not r[1]]
    for r in res:
        print("%-12s ok=%-5s lines=%d status=%s | %s" % r)
    print("\n%d/%d PASS" % (len(res) - len(bad), len(res)))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
