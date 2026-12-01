#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 — 5단계: 후보 규칙을 자가발전 연구 대기열(knowledge.db `hypotheses`)에 등록.

- 중복 방지: 조건집합의 정규화 시그니처(sha1)를 `hypotheses.trigger_sig` 와 비교하고,
  자가발전 엔진의 272 격자(strategy_registry.params_json)와도 같은 정규화로 비교한다.
- 실전 승격 없음: status 는 validated(과거 독립 검증 통과) / inconclusive(보류) / refuted(기각)만 쓴다.
  active·shadow 승격 필드(strategy_registry.status)는 건드리지 않는다.
산출: research/.p91/registration.json
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import shutil
import sqlite3

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p91")
LEDGER = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
KST = dt.timezone(dt.timedelta(hours=9))
FN = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5", "vol_ratio", "z_vol", "vcontract",
      "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac10", "tv5_share", "prior15", "ret1_sum5"]


def sig(conds):
    """조건집합 정규화 시그니처 — 열/연산/임계(6자리) 정렬 후 sha1."""
    canon = sorted((c[0], c[1], round(float(c[2]), 6)) for c in conds)
    return hashlib.sha1(json.dumps(canon, sort_keys=True).encode()).hexdigest()[:16]


def load_json(p, default=None):
    try:
        return json.load(open(p))
    except Exception:
        return default


def main():
    V = load_json(os.path.join(OUT, "verification.json"))
    D = {m: load_json(os.path.join(OUT, f"discovery_{m}.json")) for m in ("UP", "KR", "US")}
    SD = load_json(os.path.join(OUT, "signal_detail.json"), {})
    CAP = load_json(os.path.join(OUT, "capture.json"), {})
    SPEC = load_json(os.path.join(OUT, "verify_spec_20261127.json"))
    now = dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")

    bak = LEDGER + f".bak_p91_{dt.datetime.now(KST).strftime('%Y%m%dT%H%M%S')}"
    shutil.copy2(LEDGER, bak)
    con = sqlite3.connect(LEDGER, timeout=60)
    con.execute("pragma busy_timeout=60000")
    existing = {r[0] for r in con.execute("select trigger_sig from hypotheses where trigger_sig is not null")}
    grid = []
    for (pj,) in con.execute("select params_json from strategy_registry"):
        try:
            grid.append(sig(json.loads(pj) if isinstance(json.loads(pj), list) else []))
        except Exception:
            pass
    grid_sigs = set(grid)

    reg = dict(at=now, ledger=LEDGER, backup=bak, registered=[], skipped=[], spec_created_at=SPEC.get("created_at"))
    for mkt, mv in V["markets"].items():
        cap = CAP.get(mkt, {})
        sdm = {json.dumps(r["conds"], sort_keys=True): r for r in (SD.get(mkt, {}).get("rules") or [])}
        for k, r in enumerate(mv["results"], start=1):
            conds = r["conds"]
            s = sig(conds)
            v = r["verdict"]
            hid = f"P91_{mkt}_{'_'.join(c[0].upper() for c in conds)}_{r['exit'].split()[0].replace('/','')}_{k}"
            if s in existing:
                reg["skipped"].append(dict(hypothesis_id=hid, reason="동일 조건집합 이미 등록", sig=s))
                continue
            if s in grid_sigs:
                reg["skipped"].append(dict(hypothesis_id=hid, reason="자가발전 272 격자와 동일 시그니처", sig=s))
                continue
            status = {"shadow": "validated", "보류": "inconclusive", "기각": "refuted"}[v]
            det = sdm.get(json.dumps(conds, sort_keys=True), {})
            rationale = (
                f"[{mkt} 상승 지속형] 판단봉 t에서 {', '.join(f'{c[0]}{c[1]}{c[2]:.6g}' for c in conds)} 를 확인하면 "
                f"다음 60분 안 +3% 상승(사건) 확률이 IS {r['IS'].get('precision_+3')} (기준 {mv['base_rate_is'].get('+3%', mv['base_rate_is'].get(3))}), "
                f"OOS {r['OOS'].get('precision_+3')} (기준 {mv['base_rate_oos'].get('+3%')}) 로 관측됐다. "
                f"청산 규격 '{r['exit']}', 진입은 신호봉 다음 1분봉 시가, 왕복비용 반영 순손익 IS {r['IS'].get('mean_net')}% → OOS {r['OOS'].get('mean_net')}%/건."
            )
            spec = dict(
                market=mkt, decision_time="봉 마감 직후(1분봉 확정 시각 + 0~지연초)", entry="다음 1분봉 시가",
                conditions=[dict(col=c[0], col_index=FN.index(c[0]) if c[0] in FN else None, op=c[1], thr=round(float(c[2]), 8)) for c in conds],
                exit=r["exit"], hold_min=60, budget_per_day=20, cooldown_sec=1800,
                fee_roundtrip_pct=({"UP": 0.1999, "KR": 0.2999, "US": 0.1999}[mkt]),
                cost_model="편도 수수료+슬리피지 왕복 차감(시장별)", live_enabled=False,
                data=dict(IS=mv["oos_days"] and SPEC["splits"][mkt], oos_days=mv["oos_days"]))
            feats = dict(
                feature_set="online_evaluator.compute_feats f0..f17 (트레일링, 미래값 없음)",
                used={c[0]: FN.index(c[0]) if c[0] in FN else None for c in conds},
                definitions=dict(ret5="5분 로그수익률", ret15="15분", ret30="30분", ret60="60분",
                                 z_vol="5분 거래대금 z(12구간)", vcontract="ATR15/ATR60 표준편차비",
                                 range_pos="60분 레인지 내 위치", dist_high60="60분 고점 대비",
                                 log_tv60="60분 거래대금 로그"))
            discovery = dict(split=SPEC["splits"][mkt], is_metrics={k: x for k, x in r["IS"].items() if k != "per_day"},
                             search_family=D[mkt]["search"]["family_size"], n_tests=D[mkt]["search"]["n_tests"],
                             bonferroni_note="가족 크기 = 조건조합 수 × 청산 사양 7", spec_created_at=SPEC["created_at"])
            validation = dict(oos_metrics={k: x for k, x in r["OOS"].items() if k != "per_day"},
                              verdict_rule=V["verdict_rule"], P1=r["P1"], P2=r["P2"], P3=r["P3"],
                              verdict=v, reason=r["reason"], signal_detail=det,
                              capture_of_events_oos=det.get("event_capture_rate_oos"),
                              existing_strategy_capture=cap.get("+3%", {}).get("capture_rate"),
                              live_promotion_unchanged=SPEC["live_promotion_unchanged"])
            con.execute(
                """insert or replace into hypotheses(hypothesis_id,version,market,source_failure_type,source_bucket,
                   source_n,rationale,spec_json,features_json,counterexamples_json,discovery_json,validation_json,
                   holdout_json,status,trigger_sig,data_cutoff,created_at)
                   values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (hid, "p91/1.0.0", mkt, "P91_PATTERN_DISCOVERY",
                 "+".join(c[0] for c in conds), r["IS"].get("n"), rationale,
                 json.dumps(spec, ensure_ascii=False), json.dumps(feats, ensure_ascii=False),
                 json.dumps(dict(missed_event_pre=cap.get("+3%", {}).get("missed_pre"),
                                 rejected_alternatives=[x["conds"] for x in mv["results"] if x["verdict"] == "기각"]),
                            ensure_ascii=False),
                 json.dumps(discovery, ensure_ascii=False), json.dumps(validation, ensure_ascii=False),
                 None, status, s, "2026-11-27T06:52", now))
            existing.add(s)
            reg["registered"].append(dict(hypothesis_id=hid, market=mkt, status=status, sig=s,
                                          conds=conds, exit=r["exit"], verdict=v))
    con.commit()
    n_h = con.execute("select count(*) from hypotheses").fetchone()[0]
    con.close()
    reg["hypotheses_total"] = n_h
    json.dump(reg, open(os.path.join(OUT, "registration.json"), "w"), ensure_ascii=False, indent=1, default=str)
    ck = load_json(os.path.join(OUT, "checkpoint.json"), {})
    ck["register"] = dict(at=now, registered=len(reg["registered"]), skipped=len(reg["skipped"]),
                          hypotheses_total=n_h)
    ck["next"] = "shadow+report"
    json.dump(ck, open(os.path.join(OUT, "checkpoint.json"), "w"), ensure_ascii=False, indent=1)
    print(json.dumps(dict(registered=len(reg["registered"]), skipped=len(reg["skipped"]), total=n_h), ensure_ascii=False))


if __name__ == "__main__":
    main()
