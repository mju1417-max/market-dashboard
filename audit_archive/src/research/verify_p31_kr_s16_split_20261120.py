#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p31_kr_s16_split_20261120.py — 제31차 P0-3·P0-4 검증.

증명하는 것
  ① KR_S16 초기 3건(빙그레·바디텍메드·가비아, 의사결정 11-18 19:37 vs 체결가 11-18 15:30)이
     `initialization_replay` 로 옮겨져 **전진 손익·자본곡선·승률 분모에서 빠졌다**(삭제 없음).
  ② 분리 전/후 지표가 원장 버전에 1:1 병기되고, 레거시 누적(equity 0.9974 · -0.257% · 3건)이 보존된다.
  ③ prospective 채택 규칙(11-20 이후 의사결정 + 체결가가 결정 뒤)이 단위 시험으로 성립한다.
  ④ 수급 감사: 304 신호의 5일 창이 재구성되고, 11-19 신호가 11-19 수급(공표 11-20 09:00)을 썼지만
     실제 의사결정(11-20 20:14)이 공표 뒤여서 **11-19 15:30 결정에 섞이지 않았다**.
  ⑤ 같은 날 미증명 수급(공표 시각 NULL)을 쓰지 않는 가드가 코드에 있다.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
STATE = WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json"
AUDIT = RES / "kr_s16_supply_audit_20261120.json"
OUT = RES / "verify_p31_kr_s16_split_20261120.json"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RES))
import forward_tracker_kr_s16 as T  # noqa: E402

INIT_IDS = {"005180-2026-11-18", "206640-2026-11-18", "079940-2026-11-18"}


def main():
    checks = []

    def ck(name, ok, detail=""):
        checks.append(dict(check=name, ok=bool(ok), detail=str(detail)[:500]))

    st = json.loads(STATE.read_text(encoding="utf-8"))
    stats = st.get("stats") or {}
    init = st.get("initialization_replay") or []
    ids = {t.get("id") for t in init}
    ck("init_bucket_has_3", INIT_IDS <= ids, sorted(ids))
    ck("init_excluded_from_forward",
       all(t.get("excluded_from_forward") is True and t.get("bucket") == "initialization_replay"
           for t in init),
       [(t.get("id"), t.get("bucket"), t.get("replay_reason")) for t in init])
    ck("init_reason_decision_after_fill",
       all(t.get("replay_reason") == "decision_after_fill" for t in init),
       [t.get("replay_reason") for t in init])
    ck("init_not_in_open_closed",
       not (INIT_IDS & ({t.get("id") for t in st.get("open") or []}
                        | {t.get("id") for t in st.get("closed") or []})),
       "open=%d closed=%d" % (len(st.get("open") or []), len(st.get("closed") or [])))

    pros = stats.get("prospective") or {}
    ck("prospective_zero_now",
       (stats.get("n_closed") == 0 and stats.get("wins") == 0
        and float(stats.get("total_return_pct") or 0) == 0.0
        and float(stats.get("equity") or 1) == 1.0
        and pros.get("closed") == 0 and pros.get("precision") is None),
       "n_closed=%s wins=%s equity=%s total=%s precision=%s" % (
           stats.get("n_closed"), stats.get("wins"), stats.get("equity"),
           stats.get("total_return_pct"), pros.get("precision")))
    ck("prospective_rule",
       pros.get("denominator", {}).get("adoption_rule", "").startswith("의사결정일 >= 2026-11-20")
       and pros.get("denominator", {}).get("ledger_version") == 2,
       pros.get("denominator"))

    legacy = stats.get("legacy_cumulative") or {}
    ck("legacy_preserved", (legacy.get("entries") == 3
                            and abs(float(legacy.get("equity") or 0) - 0.9974) < 1e-6
                            and abs(float(legacy.get("total_return_pct") or 0) + 0.257) < 1e-6),
       "equity=%s total=%s entries=%s n_closed=%s" % (legacy.get("equity"),
                                                     legacy.get("total_return_pct"),
                                                     legacy.get("entries"), legacy.get("n_closed")))
    vers = st.get("ledger_versions") or []
    v2 = next((v for v in vers if v.get("version") == 2), None)
    ck("ledger_version_before_after",
       bool(v2 and v2.get("before") and v2.get("after")
            and v2["before"].get("open_positions") == 3 and v2["after"].get("open_positions") == 0
            and v2["before"].get("total_return_pct") == -0.257
            and v2["after"].get("total_return_pct") == 0.0),
       "%s -> %s" % ((v2 or {}).get("before"), (v2 or {}).get("after")))
    ck("buckets_counts",
       (stats.get("buckets") or {}).get("initialization_replay") == 3
       and (stats.get("buckets") or {}).get("recovery_backfill") == 6
       and (stats.get("buckets") or {}).get("prospective_forward") == 0,
       stats.get("buckets"))
    ck("recovery_backfill_kept",
       len(st.get("recovery_backfill") or []) == 6
       and all(t.get("excluded_from_forward") is True for t in st.get("recovery_backfill") or []),
       [t.get("id") for t in st.get("recovery_backfill") or []])

    # ③ 채택 규칙 단위 시험
    cases = [
        ("2026-11-20T20:00:00+09:00", "2026-11-23", True),
        ("2026-11-18T19:37:18+09:00", "2026-11-18", False),
        ("2026-11-19T10:00:00+09:00", "2026-11-19", False),
        ("2026-11-23T09:00:00+09:00", "2026-11-23", True),
        ("2026-11-23T16:00:00+09:00", "2026-11-24", True),
    ]
    got = [(d, e, T.prospective_admissible(d, e)) for d, e, _ in cases]
    ck("adoption_rule_unit",
       all(ok == exp for (_d, _e, exp), (_d2, _e2, (ok, _why)) in zip(cases, got)),
       got)

    # ④ 수급 감사
    audit = json.loads(AUDIT.read_text(encoding="utf-8"))
    s = audit["summary"]
    d19 = s.get("day_2026_11_19") or {}
    ck("audit_covers_all_signals", s["source"]["signals_audited"] == 304, s["source"])
    ck("audit_windows_reconstructed", s.get("reconstruction_match") == 304,
       "verdicts=%s" % s.get("verdicts"))
    ck("audit_availability_exact_zero",
       (s.get("availability_totals") or {}).get("exact") == 0
       and (s.get("supply_table") or {}).get("with_first_available_at") == 0,
       "exact=%s assumed=%s rows_with_faa=%s of %s" % (
           s["availability_totals"]["exact"], s["availability_totals"]["assumed"],
           s["supply_table"]["with_first_available_at"], s["supply_table"]["rows"]))
    ck("audit_1119_not_mixed",
       d19.get("n") == 89 and d19.get("n_with_1119_supply") == 89
       and d19.get("n_with_1119_supply_but_decision_before_publication") == 0
       and d19.get("decisions_after_1119_1530") is True,
       "%s" % {k: d19.get(k) for k in ("n", "n_with_1119_supply",
                                       "n_with_1119_supply_but_decision_before_publication",
                                       "decisions_after_1119_1530")})
    ck("audit_same_day_unproven_flagged",
       (s.get("same_day_used_without_availability_proof") or {}).get("count") == 58,
       (s.get("same_day_used_without_availability_proof") or {}).get("ids", [])[:4])

    src = (RES / "forward_tracker_kr_s16.py").read_text(encoding="utf-8")
    ck("same_day_unproven_guard_in_code",
       "row[2] is None and d == decision_at[:10]" in src,
       "guard present")
    ck("no_deletion_of_legacy",
       len(init) == 3 and (RES / ".s16_state_pre_split_20261120.json").exists(),
       "pre-split backup kept")

    out = dict(ok=all(c["ok"] for c in checks), n=len(checks),
               n_pass=sum(1 for c in checks if c["ok"]), checks=checks,
               numbers=dict(prospective=pros, legacy=legacy, buckets=stats.get("buckets"),
                            audit_verdicts=s.get("verdicts"),
                            audit_day_1119=d19.get("note")),
               at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("ok", "n", "n_pass")}, ensure_ascii=False))
    for c in checks:
        print(("PASS " if c["ok"] else "FAIL ") + c["check"] + " :: " + c["detail"][:180])
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
