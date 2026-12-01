#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 P1 — 실패 가설 시그니처 기반 중복 연구 차단 + 신규 가설 생성(검증 전용).

문제
  · UP 자가발전 엔진은 `GRID_VERSION=grid/1.0.0` 의 **고정 272 가설**만 매 국면(DEV)마다 다시 평가한다.
    24회 × 272 = 6,528행이 전부 'rejected' 이고 `hypotheses` 표는 0행 — 가설 공간이 자라지 않는다.
  · 기존 장치는 **입력(data_sig)** 중복만 막는다. **가설** 중복(같은 조건집합의 재등록)은 막지 않는다.
  · `failure_patterns`(gate 버킷)는 쌓이지만 새 가설 제안으로 이어지지 않는다.

이 모듈(사본 검증용, 운영 미적용)
  1) `signature(conds)` — 조건집합을 (열, 연산, 임계) 정규화 후 sha1. 임계만 다른 형제 조건은 `shape` 로 묶는다.
  2) `gate(conds, judged)` — 이미 판정된 가설이면 skip 사유를 돌려준다(정확 중복 / 임계 형제 중복 / 동결).
  3) `propose(...)` — 실패 버킷의 '아깝게 진' 가설에서 형제 임계로 새 가설을 만든다(시그니처 중복 제거).
  4) `self_test()` — 272 전부 차단, 새 제안은 통과함을 확인.

사용:
  python3 research/.p89_p0/research_dedupe.py --db <copy> --selftest
  python3 research/.p89_p0/research_dedupe.py --db <copy> --propose 20 --evaluate-segment
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parent
sys.path.insert(0, str(RESEARCH))
import auto_researcher as AR  # noqa: E402

KST = timezone(timedelta(hours=9))
NOW = lambda: datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")

# 같은 특징의 다른 임계(형제) — 새 가설을 만들 때만 쓴다(임계 탐색).
SIBLINGS = {
    "ret5_1": ["ret5_2"], "ret5_2": ["ret5_1"],
    "dh_1": ["dh_2"], "dh_2": ["dh_1"],
    "vcon_10": ["vcon_12"], "vcon_12": ["vcon_10"],
    "tv5_10": ["tv5_20"], "tv5_20": ["tv5_10"],
    "prior15_0": ["prior15_pos"], "prior15_pos": ["prior15_0"],
    "zret5_2": ["zret15_1"], "zret15_1": ["zret5_2"],
    "volr_3": ["zvol_25"], "zvol_25": ["volr_3"],
    "ret15_05": ["ret5_1"],
}


def canon(conds):
    """조건 이름 → (열, 연산, 임계) 정규화. 이름 변경·순서 변경에 흔들리지 않는다."""
    return tuple(sorted((AR.COND[c][0], AR.COND[c][1], round(float(AR.COND[c][2]), 6)) for c in conds))


def shape(conds):
    """임계만 다른 형제를 같은 모양으로 묶는 서명(열, 연산)."""
    return tuple(sorted((AR.COND[c][0], AR.COND[c][1]) for c in conds))


def signature(conds):
    return hashlib.sha1(repr(canon(conds)).encode()).hexdigest()[:16]


def load_judged(c, market):
    """strategy_registry(거부·동결)에서 판정된 시그니처를 모은다."""
    out = {}
    for r in c.execute("select rule_id, params_json, status, design_period_start, design_period_end"
                       " from strategy_registry where market=?", (market,)):
        try:
            spec = json.loads(r[1] or "[]")
        except Exception:
            continue
        names = [s.get("cond") for s in spec if s.get("cond") in AR.COND]
        if not names:
            continue
        key = signature(names)
        out.setdefault(key, dict(rule_id=r[0], status=r[2], dev=(r[3], r[4]), conds=sorted(names),
                                 shape=shape(names)))
    return out


def gate(conds, judged, dev=None, allow_same_dev=True):
    """(skip: bool, reason, matched_rule_id).

    · duplicate_signature : 같은 조건집합이 이미 판정됨 → 재연구 금지
    · threshold_variant   : 임계만 다른 형제가 이미 판정됨 → 새 근거(가설 출처) 없이는 금지
    · same_dev_judged     : 같은 DEV 구간에서 이미 판정됨
    """
    sig = signature(conds)
    hit = judged.get(sig)
    if hit:
        if dev and hit.get("dev") == tuple(dev) and allow_same_dev:
            return True, "same_dev_judged", hit["rule_id"]
        return True, "duplicate_signature", hit["rule_id"]
    sh = shape(conds)
    for other in judged.values():
        if other["shape"] == sh and other["conds"] != sorted(conds):
            return True, "threshold_variant", other["rule_id"]
    return False, None, None


def propose(c, market, run_key, limit=20):
    """실패 버킷의 '아깝게 진' 가설에서 형제 임계로 새 가설을 만든다."""
    rows = c.execute("""select candidate_key, reason, n_sel, precision, mean_net
                        from candidate_trials where market=? and run_key=?""", (market, run_key)).fetchall()
    near = []
    for r in rows:
        ck, reason, n_sel, prec, net = r
        if reason == "too_few_selected" and net is not None:
            near.append((float(net), ck))
        elif reason == "precision_not_above_baseline" and prec is not None:
            near.append((float(prec), ck))
        elif reason == "multiple_comparison_fail" and prec is not None:
            near.append((float(prec) + 1.0, ck))
    near.sort(key=lambda x: -x[0])
    judged = load_judged(c, market)
    seen = set(judged)
    out = []
    for _score, ck in near:
        conds = ck.split("+")
        for i, cn in enumerate(conds):
            for sib in SIBLINGS.get(cn, []):
                cand = sorted(set(conds[:i] + [sib] + conds[i + 1:]))
                if len(cand) != len(conds) or len(cand) > 3:
                    continue
                if len({AR.COND[x][0] for x in cand}) != len(cand):    # 같은 열 중복(같은 특징 두 임계) 금지
                    continue
                skip, why, _rid = gate(cand, judged)
                sig = signature(cand)
                if skip or sig in seen:
                    continue
                seen.add(sig)
                out.append(dict(conds=cand, candidate_key="+".join(cand), signature=sig,
                                parent=ck, parent_score=round(_score, 4), replaced=[cn, sib]))
                if len(out) >= limit:
                    return out
    return out


def eval_segment(c, market, conds_list, seg0=None):
    hold1 = int(AR.meta_get(c, market, "hold_day_i_end", 0))
    seg0 = hold1 + 1 if seg0 is None else seg0
    seg1 = c.execute("select max(day_i) from research_panel where market=?", (market,)).fetchone()[0]
    P = AR.load_panel(c, market, seg0, seg1)
    if P is None:
        return [], None
    P["sym"] = np.unique(P["syms"], return_inverse=True)[1]
    order = np.lexsort((P["ts"], P["day"]))
    n_days = int(len(np.unique(P["day"])))
    cm = {k: AR.cond_mask(k, P["F"]) for k in AR.COND}
    out = []
    for conds in conds_list:
        m = np.ones(len(P["lab"]), bool)
        for cn in conds:
            m &= cm[cn]
        met, _ = AR.eval_mask(m, P, order, n_days)
        out.append(dict(conds="+".join(conds), n_sig=met["n_sig"], n_sel=met["n_sel"],
                        precision=met["precision"], mean_net=met["mean_net"], per_day=met["per_day"]))
    return out, dict(seg=(seg0, seg1), rows=int(len(P["lab"])), days=n_days)


def self_test(c, market="UP"):
    t0 = time.time()
    judged = load_judged(c, market)
    blocked = [gate(g, judged) for g in AR.GRID]
    n_blocked = sum(1 for b in blocked if b[0])
    reasons = {}
    for b in blocked:
        if b[0]:
            reasons[b[1]] = reasons.get(b[1], 0) + 1
    run_key = c.execute("select run_key from research_runs where market=? and status='completed'"
                        " order by started_at desc limit 1", (market,)).fetchone()[0]
    prop = propose(c, market, run_key or "", limit=20)
    passed = [p for p in prop if not gate(p["conds"], judged)[0]]
    ok = (n_blocked == len(AR.GRID)) and (len(prop) == len(passed)) and len(prop) > 0
    print("[%s] self-test %s: grid 272 차단 %d (%s) · 신규 제안 %d건 중 통과 %d · %.2fs"
          % (NOW(), "PASS" if ok else "FAIL", n_blocked, reasons, len(prop), len(passed), time.time() - t0))
    return dict(ok=ok, grid=len(AR.GRID), blocked=n_blocked, reasons=reasons,
                proposed=len(prop), proposed_passed=len(passed))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(HERE / "ledger" / "knowledge_copy.db"))
    ap.add_argument("--market", default="UP")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--propose", type=int, default=0)
    ap.add_argument("--evaluate-segment", action="store_true")
    ap.add_argument("--out", default=str(HERE / "dedupe_proposal.json"))
    a = ap.parse_args(argv)
    c = sqlite3.connect(a.db, timeout=30)
    out = {}
    if a.selftest:
        out["self_test"] = self_test(c, a.market)
    if a.propose:
        run_key = c.execute("select run_key from research_runs where market=? and status='completed'"
                            " order by started_at desc limit 1", (a.market,)).fetchone()[0]
        prop = propose(c, a.market, run_key, limit=a.propose)
        out.update(run_key=run_key, proposed=prop)
        print("[%s] 신규 가설 %d건 (부모=기존 실패, 형제 임계 교체)" % (NOW(), len(prop)))
        for p in prop[:10]:
            print("    %-38s ← %s (%s→%s)" % (p["candidate_key"], p["parent"], p["replaced"][0], p["replaced"][1]))
        if a.evaluate_segment and prop:
            met, seg = eval_segment(c, a.market, [p["conds"] for p in prop])
            out["segment"] = seg
            out["segment_metrics"] = met
            withsig = [m for m in met if m["n_sel"] > 0]
            print("[%s] 신규 가설 구간 평가: %d건 중 신호 %d건 (구간 %s, %d행)"
                  % (NOW(), len(met), len(withsig), seg["seg"], seg["rows"]))
            for m in sorted(withsig, key=lambda x: -(x["mean_net"] or -9e9))[:5]:
                print("    %-38s n_sel=%-3d prec=%s net=%s" % (m["conds"], m["n_sel"], m["precision"], m["mean_net"]))
    out["generated_at"] = NOW()
    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1))
    print("[%s] 저장 %s" % (NOW(), a.out))
    return 0 if (not a.selftest or out.get("self_test", {}).get("ok")) else 2


if __name__ == "__main__":
    sys.exit(main())
