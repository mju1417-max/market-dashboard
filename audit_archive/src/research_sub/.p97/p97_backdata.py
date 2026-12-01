#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""97차 — 백데이터 JSON 조립(모든 산출물을 하나로)."""
from __future__ import annotations

import json
import os

OUT = "<WORKSPACE>/research/.p97"
DEST = "<WORKSPACE>/research/evaluation_summaries/p97_delayed_entry_pattern_search_20261127.json"


def J(name):
    p = os.path.join(OUT, name)
    return json.load(open(p)) if os.path.exists(p) else None


def trim_top(top, n=6):
    out = []
    for r in (top or [])[:n]:
        o = {k: v for k, v in r.items() if k not in ("per_day",)}
        o["per_day"] = (r.get("per_day") or {})
        out.append(o)
    return out


def main():
    spec = J("p97_spec.json")
    bm = J("build_meta.json")
    diag = J("diagnosis.json")
    s1 = J("search_results.json")
    s2 = J("stage2_results.json")
    cand = J("candidate.json")

    s1o = {}
    for m, v in (s1 or {}).items():
        s1o[m] = dict(n_tests=v.get("n_tests"), evaluated=v.get("evaluated"), is_ci_pass=v.get("is_ci_pass"),
                      is_oos_rank_corr=v.get("is_oos_rank_corr"), rank_pairs_n=v.get("rank_pairs_n"),
                      universe=v.get("universe"), survivors=v.get("survivors") or [],
                      top=trim_top(v.get("top"), 6),
                      families={k: vv for k, vv in (v.get("families") or {}).items()})
    s2o = {}
    for m, v in (s2 or {}).items():
        s2o[m] = dict(direction_is=v.get("direction_is"), n_tests=v.get("n_tests"), n_eval=v.get("n_eval"),
                      top=trim_top(v.get("top"), 6))

    data = dict(
        meta=dict(title="P97 수신지연(+3~5분) 반영 3시장 +5% 선행 패턴 집중 탐색",
                  generated_at="2026-11-27", workdir="handoffs/🔬-수신지연-반영-새-패턴-집중-탐색",
                  report="research/reports/p97_delayed_entry_pattern_search_20261127.md",
                  scripts=["research/.p97/p97_build.py", "research/.p97/p97_search.py",
                           "research/.p97/p97_diagnose.py", "research/.p97/p97_stage2.py",
                           "research/.p97/p97_candidate.py", "research/.p97/p97_backdata.py"],
                  spec="research/.p97/p97_spec.json",
                  boundaries=spec["boundaries"]),
        spec=spec,
        panels=bm,
        diagnosis=diag,
        search_stage1=s1o,
        search_stage2=s2o,
        candidate=cand,
        power=dict(note="+0.3%/건 엣지를 95% 단측·검정력 80%로 검출하는 데 필요한 표본(정규근사 6.15σ²/δ²)",
                   UP=dict(sd=3.384, n_needed=783, days_at_20perday=39),
                   KR=dict(sd=1.312, n_needed=118, days_at_20perday=6),
                   US=dict(sd=1.263, n_needed=109, days_at_20perday=6)),
        verdicts={
            "UP": dict(protocol="기각", reason="IS 4,363규칙 중 CI 하한>0 0건 · IS 최고 +0.4384(n=188)는 MID −0.651 → OOS −0.2357로 붕괴",
                       best_is_net=0.4384, mid_net=-0.651, oos_net=-0.2357),
            "KR": dict(protocol="기각", reason="IS 4,456규칙 최고가 −0.0645(음수) — 비용 차감 후 플러스 규칙 자체가 없음",
                       best_is_net=-0.0645),
            "US": dict(protocol="보류(관측 전용)", reason="눌림·수축 계열이 IS +1.36(CI 0.30~2.29) → OOS +1.84(CI −0.27~3.78, n=60, 3일). 그러나 ①OOS 3일 ②상위3건 제외 +0.75 ③UP/KR 이식 시 OOS −1.8/−0.9로 부호 반전",
                       best_is_net=1.3624, best_is_ci=[0.3007, 2.2948], oos_net=1.8395, oos_ci=[-0.2684, 3.7835],
                       transfer_up_oos=-1.8335, transfer_kr_oos=-0.9074),
            "overall": "지연(+5분) 기준 비용 차감 OOS 플러스로 살아남은 패턴 0건. 실패 원인은 지연 자체가 아니라 '지연을 감당하는(선행 10분+) 급등을 사전에 식별하지 못하는 것'."
        }
    )
    os.makedirs(os.path.dirname(DEST), exist_ok=True)
    json.dump(data, open(DEST, "w"), ensure_ascii=False, indent=1, default=str)
    print("saved", DEST, round(os.path.getsize(DEST) / 1024, 1), "KB")


if __name__ == "__main__":
    main()
