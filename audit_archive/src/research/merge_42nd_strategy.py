#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/merge_42nd_strategy.py — 시장별 실행 결과(.p42tmp/final_*.json)를 최종 백데이터 1개로 합친다.

`strategy_research_42_entry_h5.py` 는 한 번에 한 시장만 실행해 300초 예산 안에서 끝나도록 했고,
이 스크립트가 3시장 결과를 `evaluation_summaries/gpt_42nd_strategy_20261121.json` 로 병합한다.
행 단위 검증용 원자료는 `.p42/e2_rows_{market}.npz` 에 그대로 남는다.
"""
import json
from pathlib import Path

RES = Path("<WORKSPACE>/research")
TMP = RES / ".p42tmp"
OUT = RES / "evaluation_summaries" / "gpt_42nd_strategy_20261121.json"
MARKETS = ("UP", "KR", "US")

parts = {}
for mk in MARKETS:
    p = TMP / f"final_{mk}.json"
    parts[mk] = json.loads(p.read_text(encoding="utf-8"))

base = parts["UP"]
out = dict(version=base["version"], generated_at=base["generated_at"],
           merged_at=__import__("datetime").datetime.now(
               __import__("datetime").timezone(__import__("datetime").timedelta(hours=9))
           ).strftime("%Y-%m-%d %H:%M:%S"),
           script="research/strategy_research_42_entry_h5.py (시장별 실행) + research/merge_42nd_strategy.py",
           frame={}, fees={}, markets={})
for mk in MARKETS:
    out["markets"][mk] = parts[mk]["markets"][mk]
    out["frame"].update(parts[mk]["frame"])
    out["fees"].update(parts[mk]["fees"])

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
print("wrote", OUT, OUT.stat().st_size)
for mk in MARKETS:
    M = out["markets"][mk]
    print(mk, "rows", M["panel"]["rows"], "p1", M["panel"]["p1_signals"],
          "fresh_rows", M["panel"]["fresh_rows"], "e2", M["e2"]["n_signals"],
          "events", M["e1"]["n_events_total"], "elapsed", M["elapsed_s"])
