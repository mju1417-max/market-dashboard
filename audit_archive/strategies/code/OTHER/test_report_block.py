#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""04시 보고 생성기의 `p113_shadow_block` 경계 테스트 (P113 §4-3 연결 검증).

생성기를 import 해서 블록 함수만 직접 부른다(보고서 전체 재생성 없음).
파일 없음·깨진 JSON·빈 stats·정상 상태·이상 타입 5가지를 확인하고, 어떤 경우에도 예외가
밖으로 나오지 않고 1줄이 남는지 본다. 정상 상태에서는 **수치가 실제로 실려야** 한다.

  python3 runner/test_report_block.py
"""
from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
from pathlib import Path

WS = Path("<WORKSPACE>")
GEN = WS / "research" / "daily_report_generator.py"


def load_gen():
    spec = importlib.util.spec_from_file_location("drg_p113", str(GEN))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main() -> int:
    g = load_gen()
    tmpdir = Path(tempfile.mkdtemp(prefix="p113_"))
    res = []

    def run(name, content, check=None):
        p = tmpdir / ("state_" + name + ".json")
        if content is not None:
            if isinstance(content, str):
                p.write_text(content, encoding="utf-8")
            else:
                p.write_text(json.dumps(content, ensure_ascii=False), encoding="utf-8")
        g.P113_STATE = p
        try:
            blk = g.p113_shadow_block({})
            lines = blk.get("lines") or []
            data = blk.get("data") or {}
            ok = bool(lines) and isinstance(lines[0], str) and len(lines[0]) > 0
            if ok and check:
                ok = check(lines[0], data)
            res.append((name, ok, len(lines), data.get("status"), lines[0][:140]))
        except Exception as exc:                       # 예외가 새면 실패
            res.append((name, False, 0, "EXC", "%s:%s" % (type(exc).__name__, exc)))

    # 1) 파일 없음
    run("missing", None)
    # 2) 깨진 JSON
    run("broken", "{not json at all")
    # 3) 빈 객체
    run("empty", {})
    # 4) 정상 상태(합성 수치) — 수치가 실제로 실려야 한다
    good = dict(cand_id="697beb36a7248202", tier="전진검증 중 · 비거래",
                forward_at="2026-11-29 16:12:00", last_tick_at="2026-11-29 16:17:30",
                stats=dict(n_selected=23, n_closed=20, n_open=2, n_no_fill=1,
                           n_quality_ok=18, n_quality_fail=2, n_days=4,
                           mean_net=1.1024, ci_lo=0.2104, ci_hi=2.0311, win=0.6, pf=2.11,
                           tp_hit_rate=0.45, worst5=[-6.67, -3.73], top3_excl_mean=0.42,
                           mean_net_c120=0.981, mean_net_engine=1.021,
                           ep=dict(n=9, mean=1.31, ci_lo=0.1802, ci_hi=2.44),
                           maturity=dict(state="미성숙", need="청산 100건 또는 14일, 관측일 5일 이상")))
    run("normal", good, check=lambda ln, d: ("697beb36a7248202" in ln and "1.10" in ln
                                             and "품질 통과 18건" in ln and "에피소드 9건" in ln
                                             and "120분 종가 가정" in ln and d.get("status") == "ok"))
    # 5) 이상 타입(stats 가 문자열·리스트)
    run("weird_stats", dict(cand_id=None, tier=None, stats="oops", last_status={"error": "x"}))
    run("null_stats", dict(stats=None, obs=[], cursor={}))
    # 6) 스펙 불일치(spec_drift) — 상태 error 로 표시되어야 한다
    run("spec_drift", dict(cand_id="697beb36a7248202", stats={},
                           last_status={"status": "spec_drift", "note": "conds mismatch"}),
        check=lambda ln, d: d.get("status") == "error")

    bad = [r for r in res if not r[1]]
    for r in res:
        print("%-12s ok=%-5s lines=%d status=%s | %s" % r)
    print("\n%d/%d PASS" % (len(res) - len(bad), len(res)))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
