#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p31_kr_stage_20261120.py — 제31차 P0-7 검증.

증명하는 것
  ① 중간 취소 후 이어하기·원자적 게시: 30차 P0-A 검증(17/17)의 SIGKILL 재개·중복 실행·원자적 교체
     증거를 그대로 인용하고, **게시 중 강제 실패**를 새로 주입해 정본이 깨지지 않음을 확인한다.
  ② 성과 분리: gen 28 은 OOS 순손익 -0.6001(양수 거래일 0/12)이라 승격하지 않는다(promoted=false).
     규칙·수치는 백업과 1:1 동일(메타데이터만 추가).
  ③ 다음 완결 거래일(11-23) 예약 구동 시 확인 항목을 기계가 읽는 JSON 으로 남긴다.
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
STATE = WS / "scheduled-actions" / "🇰🇷-한국장-일간-재탐색" / "state" / "evolved_rules_kr.json"
BAK = STATE.with_name(STATE.name + ".bak_p31_pre_promotion")
STAGE_VERIFY = RES / "verify_kr_surge_miner_stage_20261120.json"
OUT = RES / "verify_p31_kr_stage_20261120.json"
CHECKLIST = RES / "kr_stage_20261123_checklist.json"
sys.path.insert(0, str(RES))
import surge_stage as S  # noqa: E402


def main():
    checks = []

    def ck(name, ok, detail=""):
        checks.append(dict(check=name, ok=bool(ok), detail=str(detail)[:500]))

    # ① 30차 P0-A 재개·원자성 증거(실측 파일 인용)
    sv = json.loads(STAGE_VERIFY.read_text(encoding="utf-8"))
    names = {c["check"] for c in sv["checks"]}
    ck("stage_verify_17", sv.get("n_pass") == 17 and sv.get("n") == 17,
       "%s/%s at %s" % (sv.get("n_pass"), sv.get("n"), sv.get("at")))
    ck("resume_after_kill",
       {"resume_20%", "resume_50%", "resume_80%"} <= names
       and all(c["ok"] for c in sv["checks"] if c["check"].startswith("resume_")),
       [(c["check"], c["detail"]) for c in sv["checks"] if c["check"].startswith("resume_")])
    ck("duplicate_and_corrupt_guard",
       {"duplicate_run_yields", "checkpoint_corrupt_recover", "artifact_corrupt_detected",
        "incomplete_keeps_canonical"} <= names,
       [(c["check"], c["detail"]) for c in sv["checks"]
        if c["check"] in ("duplicate_run_yields", "incomplete_keeps_canonical")])

    # ② 게시 중 강제 실패 — 정본 불변
    tmp = Path(tempfile.mkdtemp(prefix="publish_"))
    canonical = tmp / "evolved.json"
    canonical.write_text(json.dumps({"generation": 28, "markets": {"kr": {"x": 1}}}, ensure_ascii=False),
                         encoding="utf-8")
    before = canonical.read_bytes()
    real_replace = os.replace

    def boom(src, dst):
        raise OSError("simulated crash before replace")

    try:
        S.os.replace = boom
        crashed = None
        try:
            S.atomic_write_bytes(canonical, b'{"generation": 29}')
        except Exception as exc:
            crashed = "%s: %s" % (type(exc).__name__, exc)
    finally:
        S.os.replace = real_replace
    after = canonical.read_bytes()
    leftovers = sorted(p.name for p in tmp.iterdir() if p.name != canonical.name)
    ck("publish_crash_keeps_canonical", crashed is not None and before == after and not leftovers,
       "crashed=%s unchanged=%s leftovers=%s" % (crashed, before == after, leftovers))
    h = S.atomic_write_bytes(canonical, b'{"generation": 29}')
    ck("publish_atomic_success",
       json.loads(canonical.read_text())["generation"] == 29 and len(h) >= 12,
       "generation=29 sha=%s" % h[:12])

    # ③ 승격 게이트 — gen 28 실측 + 단위 시험
    doc = json.loads(STATE.read_text(encoding="utf-8"))
    kr = (doc.get("markets") or {}).get("kr") or {}
    promo = kr.get("promotion") or {}
    ck("gen28_not_promoted",
       promo.get("promoted") is False and promo.get("verdict") == "rejected_negative_oos"
       and (promo.get("oos_ev") or 0) <= 0 and (promo.get("oos_pos_days") or 0) == 0,
       "oos_n=%s ev=%s pos_days=%s verdict=%s" % (promo.get("oos_n"), promo.get("oos_ev"),
                                                  promo.get("oos_pos_days"), promo.get("verdict")))
    ck("gen28_rules_unchanged",
       BAK.exists() and ((json.loads(BAK.read_text(encoding="utf-8")).get("markets") or {})
                         .get("kr") or {}).get("rules") == kr.get("rules"),
       "backup=%s rules_equal=%s" % (BAK.name, BAK.exists()))
    cases = {
        "positive": ({"rules": [{"stage": 1, "test": {"n": 60, "ev": 0.6, "pos_days": 2, "days": 3}}]},
                     "promoted", True),
        "negative": ({"rules": [{"stage": 1, "test": {"n": 60, "ev": -0.1, "pos_days": 1, "days": 3}}]},
                     "rejected_negative_oos", False),
        "no_pos_days": ({"rules": [{"stage": 1, "test": {"n": 60, "ev": 0.2, "pos_days": 0, "days": 3}}]},
                        "rejected_negative_oos", False),
        "too_small": ({"rules": [{"stage": 1, "test": {"n": 5, "ev": 0.9, "pos_days": 1, "days": 1}}]},
                      "rejected_insufficient_oos", False),
        "no_rules": ({"rules": []}, "no_rules", False),
    }
    got = {}
    for k, (payload, verdict, promoted) in cases.items():
        p = S.promotion_gate(payload)
        got[k] = [p["verdict"], p["promoted"]]
        if p["verdict"] != verdict or p["promoted"] is not promoted:
            ck("promotion_gate_%s" % k, False, got[k])
    ck("promotion_gate_units", all(got[k][0] == v[1] and got[k][1] is v[2] for k, v in cases.items()), got)
    ck("top_level_promotion_gate",
       (doc.get("promotion_gate") or {}).get("promoted_any") is False
       and (doc.get("promotion_gate") or {}).get("version") == "p0_7_20261120",
       (doc.get("promotion_gate") or {}).get("by_market"))

    # ④ 11-23 확인 항목
    checklist = dict(
        target_trading_day="2026-11-23",
        items=[
            dict(id="K1", area="KR stage", check="surge_stage --stage status → stage=PUBLISHED, "
                 "experiment_id 의 data_cutoff=2026-11-23, units 전부 done, published.sha256 기록"),
            dict(id="K2", area="KR stage", check="게시본 generation 29 의 promotion 블록 — OOS ev>0·"
                 "pos_days>=1 이 아니면 promoted=false 유지(음수 승격 금지)"),
            dict(id="K3", area="KR stage", check="중간 취소 재개 — 회차가 40초에서 끊겼을 때 다음 회차가 "
                 "같은 체크포인트에서 이어지고 feature chunk seq 가 중복되지 않는지"),
            dict(id="K4", area="KR stage", check="원자적 게시 — .tmp 잔여 0, 재독 generation 일치, "
                 "정본 mtime 1회 갱신"),
            dict(id="K5", area="KR_S16", check="11-20 신호의 11-23 체결 — decision_at(11-20 20:54) <= "
                 "체결가(11-23 15:30), stats.prospective.entries=3, buckets.prospective_forward=3, "
                 "initialization_replay=3 유지"),
            dict(id="K6", area="KR_S16 수급", check="11-23 새 수급 행에 first_available_at 이 실제로 "
                 "찍혀 availability.exact>0 이 되는지(같은 날 미증명 행 가드 통과 여부)"),
            dict(id="K7", area="KR_VCP", check="11-23 일봉 커버리지·지어소프트 중복 진입 없음"),
            dict(id="K8", area="rotation", check="11-23 회차 recollection_ledger 에 observed/available/"
                 "evaluated 3시각과 retroactive_grading=0 기록"),
            dict(id="K9", area="monitor", check="monitor/latest.json 의 KR forward_entries=3, "
                 "forward_closed=0(20거래일 뒤 청산), research_shadow KR 는 registered_no_signal 유지"),
            dict(id="K10", area="성과 분리", check="gen 28 은 계속 promoted=false — 어떤 소비자도 "
                 "전진검증·알림에 연결하지 않았는지"),
        ],
        prepared_at=S.datetime.now(S.KST).isoformat(timespec="seconds") if hasattr(S, "KST") else None,
        note="11-23 완결 거래일 예약 구동 때 이 항목을 순서대로 확인한다.",
    )
    CHECKLIST.write_text(json.dumps(checklist, ensure_ascii=False, indent=1), encoding="utf-8")
    ck("checklist_written", len(checklist["items"]) == 10, "%d items" % len(checklist["items"]))

    out = dict(ok=all(c["ok"] for c in checks), n=len(checks),
               n_pass=sum(1 for c in checks if c["ok"]), checks=checks,
               gen28=dict(generation=doc.get("generation"), promotion=promo,
                          file_sha=S.sha_bytes(STATE.read_bytes())),
               stage_verify_reference=dict(file=STAGE_VERIFY.name, at=sv.get("at"),
                                           n=sv.get("n"), n_pass=sv.get("n_pass")),
               checklist=CHECKLIST.name,
               at=S.datetime.now(S.KST).isoformat(timespec="seconds") if hasattr(S, "KST") else None)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("ok", "n", "n_pass")}, ensure_ascii=False))
    for c in checks:
        print(("PASS " if c["ok"] else "FAIL ") + c["check"] + " :: " + c["detail"][:170])
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
