#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_b_rules.py — 제70차 트랙B 8항: 3시장 모델 경쟁 규칙 **사전 고정**.

원칙
  · C1 은 승격 불가 **기준선**으로 유지한다(문턱·쿨다운·청산 그대로, promotable=false).
  · P1·P2(54차 동결 원형)는 **동결 상태 유지** — 이 파일은 해시만 확인하고 바꾸지 않는다.
  · C(버스트 4+ 배분)·G(MAE 위험 필터)·E(이익확률 재정렬)의 개별·결합 효과를 **신규 LIVE
    미래 표본**에서 동일 조건(자본·체결·비용·MDD·CI 통일)으로 비교할 수 있도록 규칙·문턱·표본
    자격·승격 문턱을 **결과를 보기 전에** 고정한다.
  · 기존 OOS/RETRO 재사용으로 승격하지 않는다(표본 자격에 created ≥ freeze_ts 강제).
  · 평가는 표본이 승격 문턱에 미달하면 NOT_EVALUABLE 로만 기록한다(결과를 만들어내지 않는다).

CLI
  python3 research/p70_track_b_rules.py --stage freeze      # 규칙 명세 고정(+해시)
  python3 research/p70_track_b_rules.py --stage check       # 고정 해시 무결성·C1/P1/P2 동결 확인
  python3 research/p70_track_b_rules.py --stage evaluate    # 신규 LIVE 표본 평가(문턱 미달 시 NOT_EVALUABLE)
"""
from __future__ import annotations

import argparse
import statistics
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p70_track_b_common as C   # noqa: E402

FROZEN = C.FROZEN_RULES
P54_FROZEN = C.ROOT / ".p54_shadow" / "frozen_prototypes.json"

# 54차 동결 원형의 기록된 해시(변경 금지 — 대조용 상수)
P1_PARAM_SHA = "94fc4b1b5f8bba1a5f7e3675581550eaf16d51efb83c94e37341748cd4b1f718"
P2_PARAM_SHA = "d5e5e3dece66d3d42ef7f21ced55e46544452745550790049f545bd197a87e48"
P54_CODE_SHA = "3eb0854ca54424de323cfcbc267bd716446aef9240d07c4b36ab42858c0d0a32"


def _p54():
    d = C.jload(P54_FROZEN) or {}
    prot = {p.get("id"): p for p in (d.get("prototypes") or [])}
    return d, prot


def _g_threshold(quant=0.40):
    """G 필터의 절대 문턱 — **고정 시점 이전** LIVE 예측의 mae_24h 40분위(결과 미사용)."""
    con = C.db_open()
    vals = []
    for (v,) in con.execute("select mae_24h from predictions where mae_24h is not null"):
        try:
            f = float(v)
        except (TypeError, ValueError):
            continue
        if np.isfinite(f):
            vals.append(f)
    con.close()
    if len(vals) < 30:
        return None, {"n": len(vals), "note": "표본 부족"}
    q = float(np.quantile(np.array(vals), quant))
    return round(q, 8), {"n": len(vals), "quantile": quant, "threshold": round(q, 8),
                         "definition": "고정 이전 LIVE 예측의 예측 mae_24h 분포 40분위(낮을수록 위험)"}


def freeze(verbose=True):
    d54, prot = _p54()
    p1 = prot.get("P1_rule_struct") or {}
    p2 = prot.get("P2_natural_rule_chase_demote") or {}
    g_thr, g_meta = _g_threshold()
    now = C.utcnow()
    spec = {
        "schema": "p70-track-b-competing-rules/1.0.0",
        "created_at": C.now_kst(),
        "freeze_ts": int(now),
        "directive": "#13441 8항(P1 3시장 모델 경쟁 규칙 고정)",
        "author_context": "규칙·문턱·표본 자격·승격 문턱을 결과 열람 전에 고정. 이후 수정은 새 버전 동결로만.",
        "provenance": {
            "C": "p68 트랙B P1-C §3 C(동시추천 버스트) 정의 승계",
            "G": "p68 트랙B P1-C §3 G(MAE 위험 필터) 정의 승계",
            "E": "p68 트랙B P1-C §3 E(수익확률 재정렬) 정의 승계",
            "baseline": "C1 (p67/p68 고정: p5_72h ≥ 0.861486, 360분 쿨다운)",
        },
        "baseline_C1": {
            "role": "baseline", "promotable": False,
            "selection": "p5_72h ≥ 0.861486",
            "threshold": C.CUT_C1,
            "cooldown_min": C.COOLDOWN_MIN_C1,
            "exit": "24h 종가(비교 표), 72h 병기",
            "note": "C1 은 승격 불가 기준선이다. 어떤 결과가 나와도 이 파일에서 승격하지 않는다.",
        },
        "frozen_strategies": {
            "P1_rule_struct": {"status": "FROZEN", "param_sha256": p1.get("param_sha256"),
                               "code_sha256": p1.get("code_sha256"),
                               "frozen_at": p1.get("frozen_at"),
                               "expect_param_sha256": P1_PARAM_SHA,
                               "expect_code_sha256": P54_CODE_SHA,
                               "changed": p1.get("param_sha256") != P1_PARAM_SHA},
            "P2_natural_rule_chase_demote": {"status": "FROZEN", "param_sha256": p2.get("param_sha256"),
                                             "code_sha256": p2.get("code_sha256"),
                                             "frozen_at": p2.get("frozen_at"),
                                             "expect_param_sha256": P2_PARAM_SHA,
                                             "changed": p2.get("param_sha256") != P2_PARAM_SHA},
            "rule": "동결 파라미터·규칙·게이트·예산·쿨다운을 이 라운드에서 바꾸지 않는다.",
        },
        "sample_eligibility": {
            "record_type": "LIVE_PROSPECTIVE_SHADOW",
            "source": "p70_live_fast",
            "created_ge_freeze_ts": True,
            "exclude": ["HISTORICAL_REPLAY", "p69_live_import", "OOS/RETRO 재사용"],
            "reason": "고정 이후 실제 생성된 미래 예측만 승격 판정에 쓴다(재사용 OOS 승격 금지).",
            "per_market": ["UP", "KR", "US"],
            "horizon": "24h",
        },
        "common_protocol": {
            "capital": 100.0,
            "slots": [20, 100],
            "position_sizing": "capital/slots 균등, 동일 종목 중복 포지션 금지",
            "entry": "actual_created_utc 이후 시작한 첫 완결 5분봉 시가(FIRST_BAR_AFTER_CREATION_OPEN)",
            "exit": "체결시각+24h 창 종료 시점의 마지막 완결 종가(휴장 시 세션 종료 종가)",
            "costs_bps": {mk: C.MARKETS[mk]["cost_bps"] for mk in C.MARKETS},
            "cost_rule": "net% = (exit/entry-1)*100 - cost_bps/100 (왕복 비용 차감)",
            "mtm": "5분 MTM·MDD는 체결~청산 사이 완결 5분봉 종가 경로로 계산",
            "mdd": "equity(t) 최대낙폭(자본 대비 %). 동시 포지션은 합산 평가",
            "ci": "일별 클러스터 부트스트랩 95% CI(2000회, seed=70) — 사건당 순수익 평균",
            "same_conditions": "모든 규칙에 위 자본·체결·비용·MDD·CI 를 동일 적용",
        },
        "rules": {
            "C_burst4": {
                "id": "C_burst4",
                "definition": "같은 결정 라운드(시장·round_ts)에서 C1 선택(p5_72h≥0.861486) 건수 = 버스트 크기. "
                              "버스트 ≥ 4 인 라운드의 예측만 진입(24h 청산).",
                "params": {"burst_min": 4, "ranking": "p5_24h rank(원 모델)", "slots": 20, "horizon": "24h"},
                "hypothesis": "동시 다발 추천은 시장 국면 신호 → 1~3건 라운드보다 24h 순수익이 높다.",
            },
            "G_low_mae": {
                "id": "G_low_mae",
                "definition": "예측 MAE 위험(mae_24h)이 낮은 쪽만 통과. 절대 문턱은 고정 전 LIVE 예측 분포의 "
                              "40분위(mae_24h ≥ threshold)로 동결한다(결과 미사용).",
                "params": {"score": "mae_24h(모델 예측, 음수)", "keep": "score ≥ threshold",
                           "threshold_mae_24h": g_thr, "quantile_source": g_meta,
                           "slots": 20, "horizon": "24h"},
                "hypothesis": "상승 이후 낙폭 위험이 큰 종목을 제외하면 순수익·MDD가 개선된다.",
            },
            "E_expnet_rank": {
                "id": "E_expnet_rank",
                "definition": "상승확률(p5_24h) 순위 대신 비용차감 기대순이익(expnet_24h) 순위로 재정렬해 "
                              "라운드별 상위 20%만 진입(24h 청산).",
                "params": {"score": "expnet_24h", "top_pct_per_round": 0.20,
                           "slots": 20, "horizon": "24h"},
                "hypothesis": "상승확률이 아니라 비용 차감 이익확률로 줄 세우면 손실이 줄어든다.",
            },
            "CG": {"id": "CG", "combine": ["C_burst4", "G_low_mae"],
                   "definition": "버스트≥4 라운드 ∩ 저위험(mae_24h ≥ threshold)"},
            "CE": {"id": "CE", "combine": ["C_burst4", "E_expnet_rank"],
                   "definition": "버스트≥4 라운드 ∩ expnet 라운드 상위20%"},
            "GE": {"id": "GE", "combine": ["G_low_mae", "E_expnet_rank"],
                   "definition": "저위험 ∩ expnet 라운드 상위20%"},
            "CGE": {"id": "CGE", "combine": ["C_burst4", "G_low_mae", "E_expnet_rank"],
                    "definition": "버스트≥4 ∩ 저위험 ∩ expnet 상위20% (세 후보 전부 적용)"},
        },
        "promotion_gate": {
            "min_trades": 300,
            "min_distinct_days": 5,
            "ci95_lower_gt_zero": True,
            "daily_consistency_min_share": 0.60,
            "single_day_contribution_max_share": 0.50,
            "min_markets": 2,
            "must_beat": "C1(기준선) 대비 사건당 순수익·MDD 동시 개선",
            "decision": "게이트 전부 충족 + 1회 평가만 승격 후보. 미달이면 승격 없음(재최적화 금지).",
        },
        "evaluation_status": "NOT_EVALUABLE_UNTIL_SAMPLE",
        "bounds": {"operating_change": 0, "orders": 0, "reservations": 0, "github_push": 0},
    }
    spec["spec_sha256"] = C.sha_obj({k: v for k, v in spec.items() if k != "spec_sha256"})
    C.jsave(FROZEN, spec)
    C.log_stage(f"rules freeze ts={now} sha={spec['spec_sha256'][:16]} g_thr={g_thr} n_rules={len(spec['rules'])}")
    return spec


def check(verbose=True):
    spec = C.jload(FROZEN) or {}
    d54, prot = _p54()
    p1 = prot.get("P1_rule_struct") or {}
    p2 = prot.get("P2_natural_rule_chase_demote") or {}
    body = {k: v for k, v in spec.items() if k != "spec_sha256"}
    out = {
        "generated_at": C.now_kst(),
        "spec_present": bool(spec),
        "spec_sha_matches": bool(spec) and C.sha_obj(body) == spec.get("spec_sha256"),
        "p1_unchanged": p1.get("param_sha256") == P1_PARAM_SHA
                        and p1.get("code_sha256") == P54_CODE_SHA,
        "p2_unchanged": p2.get("param_sha256") == P2_PARAM_SHA,
        "c1_baseline": {
            "threshold": (spec.get("baseline_C1") or {}).get("threshold"),
            "promotable": (spec.get("baseline_C1") or {}).get("promotable"),
            "code_threshold": C.CUT_C1, "code_cooldown": C.COOLDOWN_MIN_C1,
            "unchanged": (spec.get("baseline_C1") or {}).get("threshold") == C.CUT_C1,
        },
        "freeze_ts": spec.get("freeze_ts"),
        "freeze_at": C.kst(spec["freeze_ts"]) if spec.get("freeze_ts") else None,
        "n_rules": len(spec.get("rules") or {}),
    }
    out["ok"] = all([out["spec_present"], out["spec_sha_matches"], out["p1_unchanged"],
                     out["p2_unchanged"], out["c1_baseline"]["unchanged"],
                     out["c1_baseline"]["promotable"] is False])
    C.jsave(C.OUT70 / "rules_frozen_check.json", out)
    return out


# ─────────────────────────────────────────────────────────────── 평가(표본 게이트)
def _samples(spec):
    """고정 이후 생성·확정된 24h LIVE 표본만."""
    con = C.db_open()
    rows = con.execute(
        "select p.pred_id,p.market,p.symbol,p.actual_created_utc,p.burst_size,p.rank_in_market,"
        "p.n_market_rows,p.p5_24h,p.p5_72h,p.mae_24h,p.expnet_24h,o.net_pct,o.fill_ts,o.window_end_ts "
        "from predictions p join outcomes o on o.pred_id=p.pred_id and o.horizon='24h' "
        "join prediction_status s on s.pred_id=p.pred_id and s.horizon='24h' "
        "where p.source='p70_live_fast' and p.actual_created_utc>=? and s.status='CONFIRMED' "
        "order by p.actual_created_utc", (int(spec["freeze_ts"]),)).fetchall()
    con.close()
    cols = ["pred_id", "market", "symbol", "created", "burst", "rank", "n_round",
            "p5_24h", "p5_72h", "mae_24h", "expnet_24h", "net_pct", "fill_ts", "window_end_ts"]
    return [dict(zip(cols, r)) for r in rows]


def _boot_ci(v, days, n=2000, seed=70):
    v = np.asarray(v, float)
    if v.size < 3:
        return [None, None]
    rng = np.random.default_rng(seed)
    d = np.asarray(days)
    ud = np.unique(d)
    means = []
    for _ in range(n):
        pick = rng.choice(ud, ud.size, replace=True)
        idx = np.concatenate([np.flatnonzero(d == p) for p in pick])
        if idx.size:
            means.append(float(v[idx].mean()))
    if not means:
        return [None, None]
    return [round(float(np.percentile(means, 2.5)), 4), round(float(np.percentile(means, 97.5)), 4)]


def _select(rule, rows, spec):
    r = rule
    if r == "C1":
        return [x for x in rows if x["p5_72h"] is not None and x["p5_72h"] >= C.CUT_C1]
    if r == "C_burst4":
        return [x for x in rows if (x["burst"] or 0) >= 4]
    thr = ((spec["rules"]["G_low_mae"]["params"] or {}).get("threshold_mae_24h"))
    if r == "G_low_mae":
        return [x for x in rows if x["mae_24h"] is not None and thr is not None and x["mae_24h"] >= thr]
    if r == "E_expnet_rank":
        out = []
        by = {}
        for x in rows:
            by.setdefault((x["market"], x["fill_ts"]), []).append(x)
        for _, grp in by.items():
            grp2 = sorted(grp, key=lambda z: -(z["expnet_24h"] if z["expnet_24h"] is not None else -1e9))
            k = max(1, int(round(len(grp2) * 0.20)))
            out += grp2[:k]
        return out
    parts = {"CG": ["C_burst4", "G_low_mae"], "CE": ["C_burst4", "E_expnet_rank"],
             "GE": ["G_low_mae", "E_expnet_rank"], "CGE": ["C_burst4", "G_low_mae", "E_expnet_rank"]}
    if r in parts:
        keep = rows
        for p in parts[r]:
            sel = {id(x) for x in _select(p, keep, spec)}
            keep = [x for x in keep if id(x) in sel]
        return keep
    return []


def _portfolio(rows, slots=20):
    """시간순 단순 포트폴리오(동일종목 중복 금지) — 사건당 순수익·총수익·실현 MDD."""
    if not rows:
        return {"n": 0}
    per_slot = 100.0 / slots
    open_until = {}
    eq = 100.0
    peak = 100.0
    mdd = 0.0
    trades = []
    for x in sorted(rows, key=lambda z: (z["fill_ts"] or 0)):
        sym = x["symbol"]
        t0 = x["fill_ts"] or 0
        if open_until.get(sym, 0) > t0:
            continue
        if sum(1 for u in open_until.values() if u > t0) >= slots:
            continue
        pnl = per_slot * (x["net_pct"] / 100.0)
        eq += pnl
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
        open_until[sym] = x["window_end_ts"] or t0
        trades.append(x)
    return {"n": len(trades), "total_net_pct": round(eq - 100.0, 3), "mdd_pct": round(mdd, 3),
            "per_trade_mean_pct": round(float(np.mean([t["net_pct"] for t in trades])), 4)}


def evaluate(verbose=True):
    spec = C.jload(FROZEN) or {}
    if not spec:
        raise SystemExit("먼저 --stage freeze")
    rows = _samples(spec)
    gate = spec["promotion_gate"]
    out = {"generated_at": C.now_kst(), "freeze_ts": spec.get("freeze_ts"),
           "n_confirmed_24h_after_freeze": len(rows),
           "gate": gate, "by_rule": {}, "status": None}
    days = sorted({int(x["created"] // 86400) for x in rows})
    if len(rows) < gate["min_trades"] or len(days) < gate["min_distinct_days"]:
        out["status"] = "NOT_EVALUABLE"
        out["reason"] = (f"확정 24h 표본 {len(rows)}건·{len(days)}일 < 게이트 "
                         f"({gate['min_trades']}건·{gate['min_distinct_days']}일)")
    for r in ("C1", "C_burst4", "G_low_mae", "E_expnet_rank", "CG", "CE", "GE", "CGE"):
        sel = _select(r, rows, spec) if rows else []
        s = {"n": len(sel)}
        if sel:
            v = [x["net_pct"] for x in sel]
            s["mean_net_pct"] = round(float(np.mean(v)), 4)
            s["win_rate"] = round(float(np.mean([1 if y > 0 else 0 for y in v])), 4)
            s["ci95"] = _boot_ci(v, [int(x["created"] // 86400) for x in sel])
            s["portfolio_20"] = _portfolio(sel, 20)
            s["distinct_days"] = len({int(x["created"] // 86400) for x in sel})
            s["markets"] = sorted({x["market"] for x in sel})
            s["gate_pass"] = bool(
                s["n"] >= gate["min_trades"] and s["distinct_days"] >= gate["min_distinct_days"]
                and (s["ci95"][0] or -1) > 0 and len(s["markets"]) >= gate["min_markets"])
        out["by_rule"][r] = s
    out["status"] = out.get("status") or "EVALUABLE"
    C.jsave(C.OUT70 / "competing_rules_eval.json", out)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["freeze", "check", "evaluate"])
    a = ap.parse_args()
    if a.stage == "freeze":
        s = freeze()
        print(C.json.dumps({"freeze_ts": s["freeze_ts"], "spec_sha256": s["spec_sha256"],
                            "g_threshold": (s["rules"]["G_low_mae"]["params"] or {}).get("threshold_mae_24h"),
                            "n_rules": len(s["rules"])}, ensure_ascii=False))
    elif a.stage == "check":
        print(C.json.dumps(check(), ensure_ascii=False))
    else:
        print(C.json.dumps(evaluate(), ensure_ascii=False)[:1500])


if __name__ == "__main__":
    main()
