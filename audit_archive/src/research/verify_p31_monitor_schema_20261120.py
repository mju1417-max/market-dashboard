#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p31_monitor_schema_20261120.py — 제31차 P0-1·P0-2 검증.

증명하는 것
  ① 전진검증(`forward_*`)과 연구 Shadow(`research_shadow_*`·`shadow_*`)가 **다른 이름·다른 분모**로 분리됐고,
     옛 혼용 키(`shadow_signals_measured`·`candidate_count`)는 null + deprecated 사유로만 남는다.
  ② 3시장 합계가 트랙 표와 1:1 일치하고(consistency), totals 도 그 합계를 권위 값으로 쓴다.
  ③ 후보 스키마(raw_lab_candidate_rows·hypotheses_tested·dev_pass·val_pass·frozen_candidate_count·
     prospective_shadow_registered·rejected_count)가 3시장 공통으로 실리고, null=미측정/0=실제 0 규약이 있다.
  ④ 공개 문서에 절대경로·전화번호·이메일이 없다.
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import monitor_research_20261120 as MR  # noqa: E402
import collab_ledger as C  # noqa: E402
import export_dashboard_json as E  # noqa: E402

OUT = RES / "verify_p31_monitor_schema_20261120.json"
SPLIT = ("forward_signals_observed", "forward_closed", "forward_entries", "forward_open",
         "forward_wins", "forward_sum_pnl_pct", "forward_tracks", "forward_denominator")
SHADOW = ("research_shadow_registered", "research_shadow_signals_prospective",
          "research_shadow_signals_historical_replay", "shadow_labelled", "shadow_tp",
          "shadow_fp", "shadow_censored", "shadow_pending", "shadow_denominator",
          "shadow_source_ledger", "latency_exact_count", "latency_assumed_count", "shadow_status")
CAND = ("raw_lab_candidate_rows", "hypotheses_tested", "dev_pass", "val_pass",
        "frozen_candidate_count", "prospective_shadow_registered", "rejected_count",
        "candidate_denominator", "candidate_source_ledger", "experiment_sha")


def main():
    checks = []

    def ck(name, ok, detail=""):
        checks.append(dict(check=name, ok=bool(ok), detail=str(detail)[:500]))

    res = MR.build()
    status = E.build_status()
    doc = C.build_latest(status, res)
    mk = res["markets"]
    cons = res.get("consistency") or {}
    tot = doc["totals"]

    ck("schema_version_3", res.get("schema") == 3 and tot.get("research_schema") == 3,
       "research schema=%s, totals research_schema=%s" % (res.get("schema"), tot.get("research_schema")))
    ck("protocol_version", bool(res.get("protocol_version")) and bool(tot.get("protocol_version")),
       "%s / %s" % (res.get("protocol_version"), tot.get("protocol_version")))

    # ① 필드 존재·혼용 제거
    for m, d in mk.items():
        miss_f = [k for k in SPLIT if k not in d]
        miss_s = [k for k in SHADOW if k not in d]
        miss_c = [k for k in CAND if k not in d]
        ck("fields_%s" % m, not (miss_f or miss_s or miss_c),
           "missing forward=%s shadow=%s cand=%s" % (miss_f, miss_s, miss_c))
        ck("deprecated_null_%s" % m,
           d.get("shadow_signals_measured") is None and d.get("candidate_count") is None
           and isinstance(d.get("deprecated_keys"), dict) and d["deprecated_keys"],
           "deprecated=%s" % (list((d.get("deprecated_keys") or {}).keys())))
        ck("denominators_%s" % m,
           isinstance(d.get("forward_denominator"), dict) and isinstance(d.get("shadow_denominator"), dict)
           and isinstance(d.get("candidate_denominator"), dict)
           and bool(d["forward_denominator"].get("definition"))
           and bool(d["forward_denominator"].get("source_ledger"))
           and bool(d["shadow_denominator"].get("precision")),
           "forward tracks=%s" % (d["forward_denominator"].get("tracks")))
        fwd_track = sum(int((t or {}).get("signals") or 0) for t in (d.get("forward_tracks") or []))
        ck("forward_equals_tracks_%s" % m, int(d.get("forward_signals_observed") or 0) == fwd_track,
           "%s vs tracks %s" % (d.get("forward_signals_observed"), fwd_track))

    # ② 3시장 합계
    ck("sum_signals", cons.get("forward_signals_sum") == sum(int(d["forward_signals_observed"]) for d in mk.values()),
       cons.get("forward_by_market"))
    ck("sum_closed", cons.get("forward_closed_sum") == sum(int(d["forward_closed"] or 0) for d in mk.values()),
       cons.get("forward_closed_by_market"))
    ck("totals_match_consistency",
       tot.get("forward_signals_observed") == cons.get("forward_signals_sum")
       and tot.get("forward_closed") == cons.get("forward_closed_sum")
       and tot.get("forward_research_consistent") is True,
       "totals=%s/%s delta=%s" % (tot.get("forward_signals_observed"), tot.get("forward_closed"),
                                  tot.get("forward_research_delta")))

    # ③ 분리(전진 ≠ shadow, 합산 금지)
    ck("shadow_separate",
       cons.get("shadow_separate_from_forward") is True
       and tot.get("research_shadow_signals_prospective") == cons.get("research_shadow_prospective_sum")
       and tot.get("forward_signals_observed") != tot.get("research_shadow_signals_prospective"),
       "forward=%s shadow_prospective=%s" % (tot.get("forward_signals_observed"),
                                             tot.get("research_shadow_signals_prospective")))
    up = mk.get("upbit") or {}
    ck("shadow_arithmetic_upbit",
       (up.get("shadow_labelled") is not None and up.get("shadow_tp") is not None
        and up.get("shadow_fp") is not None
        and up["shadow_labelled"] == (up["shadow_tp"] + up["shadow_fp"])),
       "labelled=%s tp=%s fp=%s censored=%s pending=%s prospective=%s" % (
           up.get("shadow_labelled"), up.get("shadow_tp"), up.get("shadow_fp"),
           up.get("shadow_censored"), up.get("shadow_pending"),
           up.get("research_shadow_signals_prospective")))
    ck("shadow_signal_ids", isinstance(up.get("shadow_signal_ids"), list),
       "ids=%s" % ((up.get("shadow_signal_ids") or [])[:3]))
    ck("shadow_exact_vs_assumed",
       up.get("latency_exact_count") is not None and up.get("latency_assumed_count") is not None
       and (up.get("latency_exact_count") or 0) + (up.get("latency_assumed_count") or 0)
       == (up.get("research_shadow_signals_prospective") or 0),
       "exact=%s assumed=%s prospective=%s" % (up.get("latency_exact_count"),
                                               up.get("latency_assumed_count"),
                                               up.get("research_shadow_signals_prospective")))

    # ④ null/0 규약 표기
    rules = []
    for m, d in mk.items():
        for k in CAND + ("shadow_tp", "shadow_fp", "shadow_censored", "shadow_labelled"):
            if d.get(k) is None:
                rules.append("%s.%s=null" % (m, k))
    ck("null_vs_zero_documented",
       all(("null_means" in d and "zero_means" in d) for d in mk.values()),
       "null fields=%s" % rules[:8])

    # ⑤ 공개 문서 위생(절대경로/전화/이메일)
    blob = json.dumps(doc, ensure_ascii=False)
    bad = []
    if "<WORKSPACE>" in blob or "/home/" in blob or re.search(r"[A-Za-z]:\\\\", blob):
        bad.append("absolute_path")
    if re.search(r"\+82\s?10-?\d{4}-?\d{4}", blob):
        bad.append("phone")
    if re.search(r"[\w.+-]+@[\w-]+\.[\w.]+", blob):
        bad.append("email")
    if re.search(r"(ghp_|github_pat_|Bearer\s)", blob):
        bad.append("token")
    ck("public_hygiene", not bad, bad or "clean")

    # ⑥ 실제 게시 본문 크기·키 목록(게시 전 확인용)
    body = json.dumps(doc, ensure_ascii=False, indent=1) + "\n"
    ck("publish_body", len(body) > 1000 and '"forward_signals_observed"' in body
       and '"research_shadow_signals_prospective"' in body, "%d bytes" % len(body))

    out = dict(ok=all(c["ok"] for c in checks), n=len(checks),
               n_pass=sum(1 for c in checks if c["ok"]), checks=checks,
               totals={k: tot.get(k) for k in ("forward_signals_observed", "forward_closed",
                                               "research_shadow_signals_prospective",
                                               "research_shadow_labelled", "research_shadow_tp",
                                               "research_shadow_fp", "research_shadow_censored")},
               at=MR.iso())
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=1)[:4000])
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
