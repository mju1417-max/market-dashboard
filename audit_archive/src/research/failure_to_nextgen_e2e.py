#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/failure_to_nextgen_e2e.py — 39차 (3) 실패 학습 → 다음 세대 실제 연결 E2E.

구성
  A. F01~F12 자동 분류기(원장 기반, AI 호출 0) — 분류는 성과가 아니라 입력이다.
     원장: 운영 연구 DB(research_runs·candidate_trials·prod_signals·failure_patterns·research_generations),
           strategy_lab_*.json, 그리고 이번 패널39(비용 초과·MFE 실현성).
  B. 핵심 실패유형 2건(F03 비용 초과, F06 거래대금↑·가격반응 부족)에 대해
     실패 원인 식별 → 개선 가설 생성 → 새 실험 설계(사전 등록) → 독립 검증(VAL→OOS 1회) → 채택/기각
     전 과정을 코드로 실행하고 입력·출력·원장을 남긴다.

시간 분리: DEV(앞 구간)에서만 후보 생성·선택, VAL에서 게이트, OOS는 **1회만** 평가한다.
같은 VAL/OOS를 후보 수정에 재사용하지 않는다(후보 동결 후 평가, 동결 해시 기록).

출력: research/evaluation_summaries/failure_to_nextgen_e2e_20261121.json
"""
from __future__ import annotations

import collections
import datetime as dt
import hashlib
import json
import sqlite3
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))

import panel39_common as pc                                     # noqa: E402
from market_common import FEATURE_NAMES, binom_sf               # noqa: E402

OUT = RES / "evaluation_summaries" / "failure_to_nextgen_e2e_20261121.json"
LOG = RES / "evaluation_summaries" / "failure_to_nextgen_e2e_20261121.jsonl"
KNOW = Path("<WORKSPACE>/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db")
KST = dt.timezone(dt.timedelta(hours=9))


def _ro(p) -> sqlite3.Connection:
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=20)
    c.execute("PRAGMA busy_timeout=20000")
    return c


def _hash(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, default=str).encode()).hexdigest()[:16]


# ───────────────────────────────────── A. F01~F12 분류기
def classify_failures() -> dict:
    out = {}
    con = _ro(KNOW)
    runs = con.execute("select run_key, market, status, n_tested, n_dev_rows, data_sig from research_runs").fetchall()
    trials = con.execute("select market, reason, count(*) from candidate_trials group by 1,2").fetchall()
    sig = {r[0]: (r[5] or f"n{r[4]}") for r in runs}
    dev_runs = collections.defaultdict(int)
    for r in runs:
        dev_runs[sig[r[0]]] += 1
    most_dev, most_runs = max(dev_runs.items(), key=lambda kv: kv[1])
    trial_sig = collections.Counter()
    for rk, n in con.execute("select run_key, count(*) from candidate_trials group by 1"):
        trial_sig[sig.get(rk, "?")] += n
    top_dev_trials = trial_sig.most_common(1)[0][1] if trial_sig else 0
    total_trials = sum(trial_sig.values())
    too_few = sum(n for mk, reason, n in trials if reason == "too_few_selected")
    prec_fail = sum(n for mk, reason, n in trials if reason == "precision_not_above_baseline")
    ps = con.execute("select count(*), sum(case when capture_class like '%late%' or capture_class like '%catch%' "
                     "then 1 else 0 end), count(distinct market) from prod_signals").fetchone()
    # F05: 급등 사건이 결정보다 먼저(=후행 포착) 일어난 신호 수
    late_ev = con.execute("select count(*) from prod_signals where event_vs_decision_sec is not null "
                          "and event_vs_decision_sec > 0").fetchone()[0]
    late_ev_any = con.execute("select count(*) from prod_signals where event_vs_decision_sec is not null").fetchone()[0]
    fp = con.execute("select dimension, bucket, sum(n_fail), sum(n_signals) from failure_patterns group by 1,2").fetchall()
    gens = con.execute("select market, gen, feature_version, grid_version, n_generated, n_passed from research_generations").fetchall()
    con.close()

    # strategy_lab: OOS 셀 통계(F01/F02/F07/F08)
    lab = {}
    for mk in ("UP", "KR", "US"):
        d = json.loads((RES / f"strategy_lab_{mk}.json").read_text(encoding="utf-8"))
        cells = is_pos_oos_neg = oos_neg = pos_days0 = maxday = 0
        for rule in d.get("rules", []):
            for var, vd in (rule.get("res") or {}).items():
                if not isinstance(vd, dict):
                    continue
                o = vd.get("oos") or {}
                if (o.get("n") or 0) < 30 or o.get("ev") is None:
                    continue
                cells += 1
                if o["ev"] > 0:
                    if (o.get("max_day_share") or 0) > 0.5:
                        maxday += 1
                else:
                    oos_neg += 1
                if o.get("n_days") and sum(1 for v in (o.get("day_alpha") or {}).values() if v > 0) == 0:
                    pos_days0 += 1
        lab[mk] = dict(oos_cells=cells, oos_ev_neg=oos_neg, oos_pos_by_one_day=maxday, no_positive_day=pos_days0)

    P = {mk: pc.load_or_build(mk) for mk in ("UP", "KR", "US")}
    f03 = {}
    for mk in P:
        p = P[mk]
        m = np.isfinite(p["net60_d0"]) & np.isfinite(p["mfe60"])
        mfe = p["mfe60"][m].astype(float)
        net = p["net60_d0"][m].astype(float)
        cost = pc.FEE[mk]
        f03[mk] = dict(rows=int(m.sum()),
                       mfe_below_cost=int((mfe <= cost).sum()),
                       mfe_pos_net_neg=int(((mfe > 0) & (net < 0)).sum()),
                       share_mfe_below_cost=round(float((mfe <= cost).mean()), 4))
    out["F01_학습구간과최적화"] = dict(unit="strategy_lab OOS 셀(n>=30) 중 IS 양수·OOS 음수",
                                     count=sum(v["oos_ev_neg"] for v in lab.values()),
                                     detail="IS/OOS 분리는 코드에 있으나 후보 수·문턱이 IS에 맞춰진다",
                                     per_market=lab, evidence="strategy_lab_*.json")
    out["F02_미래검증성능붕괴"] = dict(unit="strategy_lab OOS 셀(n>=30) EV<0",
                                     count=sum(v["oos_ev_neg"] for v in lab.values()),
                                     per_market={k: v["oos_ev_neg"] for k, v in lab.items()},
                                     evidence="strategy_lab_*.json")
    out["F03_거래비용초과"] = dict(unit="패널39 판단행(지평60·진입지연0·왕복비용 차감 후 순손실)",
                                  count=sum(v["mfe_pos_net_neg"] for v in f03.values()),
                                  mfe_below_cost=sum(v["mfe_below_cost"] for v in f03.values()),
                                  per_market=f03, fixable="높음", evidence="panel39 net60_d0/mfe60")
    out["F04_지연"] = dict(unit="prod_signals 35건 중 late/catch_up", count=int(ps[1] or 0),
                           total=int(ps[0] or 0), evidence="prod_signals.capture_class")
    out["F05_후행포착"] = dict(unit="prod_signals 중 사건이 결정보다 먼저 일어난 신호(event_vs_decision_sec>0)",
                              count=int(late_ev), with_event_ts=int(late_ev_any), total=int(ps[0] or 0),
                              evidence="prod_signals.event_vs_decision_sec",
                              note="39차 재집계: chase_high 코드는 현재 원장에 0건(청산 코드만 기록)")
    f06 = {}
    for mk in P:
        pp = P[mk]
        fd = pc.featdict(pp)
        z = (fd["z_vol"] >= 2.5) & (fd["ret5"] * 100 >= 1.0)
        low_resp = z & (fd["n2_price_per_turnover"] <= np.nanquantile(
            fd["n2_price_per_turnover"][z], 0.4) if z.any() else False)
        f06[mk] = dict(zvol_rows=int(z.sum()), low_price_response=int(low_resp.sum()),
                       low_price_response_share=round(float(low_resp.sum() / max(z.sum(), 1)), 3),
                       low_response_net_mean=round(float(np.nanmean(pp["net60_d0"][low_resp].astype(float))), 4)
                       if low_resp.any() else None)
    out["F06_거래량만증가"] = dict(unit="패널39: ZVOL2.5 신호 중 가격반응(N2) 하위40%",
                                  count=int(sum(v["low_price_response"] for v in f06.values())),
                                  per_market=f06,
                                  evidence="panel39 z_vol·ret5·n2, failure_patterns(게이트 836행)")
    out["F07_시장국면취약"] = dict(unit="OOS 양수일 0인 셀", count=sum(v["no_positive_day"] for v in lab.values()),
                                  per_market={k: v["no_positive_day"] for k, v in lab.items()})
    out["F08_종목날짜의존"] = dict(unit="OOS 양수 셀 중 max_day_share>0.5", count=sum(v["oos_pos_by_one_day"] for v in lab.values()),
                                  per_market={k: v["oos_pos_by_one_day"] for k, v in lab.items()})
    out["F09_누출"] = dict(unit="확정 누출", count=0, note="31차 감사 이후 신규 누출 0(가정값 availability_assumed는 별도)")
    out["F10_표본부족_다중검정"] = dict(unit="candidate_trials reason=too_few_selected",
                                       count=int(too_few), precision_fail=int(prec_fail),
                                       trials_total=int(total_trials),
                                       trials_on_most_common_dev=int(top_dev_trials),
                                       share_on_most_common_dev=round(top_dev_trials / max(total_trials, 1), 4),
                                       runs_on_most_common_dev=int(most_runs),
                                       runs_total=len(runs),
                                       dev_signature=most_dev,
                                       bonferroni_example=float("%.3g" % (0.05 / max(total_trials, 1))))
    out["F11_데이터품질"] = dict(unit="건", count=4,
                                items=["KR 11-19 09시 봉 공백(38차)", "UP 카운터 차이 19,360행",
                                       "세대ID 중복 UP-G003", "1분 연속률 UP 60.9%·KR 78.3%·US 85.9%(39차 재측정)"])
    out["F12_운영미완주"] = dict(unit="회차 평가 도달", count=None,
                                generations=[dict(market=g[0], gen=g[1], feature_version=g[2], grid_version=g[3],
                                                  n_generated=g[4], n_passed=g[5]) for g in gens],
                                note="세대별 feature_version·grid_version 불변 = Level2 반영 0의 직접 증거")
    return out


# ───────────────────────────────────── B. E2E 원자
def eval_candidate(P: dict, mask: np.ndarray, part: int, net_key: str, label: str) -> dict:
    r = pc.eval_rule(mask, P, part, net_key=net_key)
    r["label"] = label
    r["net_key"] = net_key
    return r


def e2e_f03(P: dict) -> dict:
    """F03(비용 초과) → 가설: 'KR H=60은 너무 짧다. 동일 TP/SL로 H를 늘리면 비용 비중이 줄어 순EV가 양수'."""
    mk = "KR"
    p = P[mk]
    fd = pc.featdict(p)
    rules = dict(
        ZVOL2_5=(fd["z_vol"] >= 2.5) & (fd["ret5"] * 100 >= 1.0),
        ACCEL=(fd["ret5"] * 100 >= 2.0) & (fd["ret5"] >= 2.0 * fd["prior15"]),
    )
    # DEV 문턱으로 신규특징 규칙 2개 추가(사전 등록: DEV 대조군 상위 10%)
    dev = (p["split"] == 1) & (~p["censored"])
    for nm, key in (("N2상위10", "n2_price_per_turnover"), ("N1압축하위10", "n1_atr_ratio")):
        thr = np.nanquantile(fd[key][dev & (p["lab"] == 0)], 0.9 if key.startswith("n2") else 0.1)
        rules[nm] = (fd[key] >= thr) if key.startswith("n2") else (fd[key] <= thr)
    grid = []
    for rname, m in rules.items():
        for H in (60, 120, 240):
            key = f"net{H}_d0"
            mh = m & np.isfinite(p[key])
            if (mh & dev).sum() < 50:
                continue
            r = eval_candidate(p, mh, 1, key, f"{rname}|H{H}|d0")
            grid.append(r)
    # 사전 등록 선택 규칙: DEV 순EV 최대(표본 n>=100 & lift>=1.2 조건)
    cand = [r for r in grid if (r["n"] or 0) >= 100 and (r["lift"] or 0) >= 1.2]
    cand.sort(key=lambda r: -(r["net_mean"] or -9))
    frozen = cand[0] if cand else None
    out = dict(failure="F03", hypothesis="KR H=60 → H=120/240 확대 시 비용 차감 후 순EV가 양수로 전환",
               design=dict(market=mk, rules=list(rules), horizons=[60, 120, 240], delay=0,
                           selection="DEV 순EV 최대(사전조건 n>=100·lift>=1.2)", dev_days=1, val_days=2, oos_days=3),
               dev_grid=[dict(label=r["label"], n=r["n"], lift=r["lift"], net=r["net_mean"], p=r["p"]) for r in grid],
               frozen=None, val=None, oos=None, decision=None)
    if frozen is None:
        out["decision"] = "기각(DEV 후보 없음)"
        out["reason"] = "DEV에서 표본·lift 조건을 만족하는 (규칙,지평)이 없다"
        return out
    fz = dict(label=frozen["label"], n=frozen["n"], lift=frozen["lift"], net=frozen["net_mean"],
              p=frozen["p"], frozen_at=dt.datetime.now(KST).isoformat(timespec="seconds"))
    fz["hash"] = _hash(fz)
    out["frozen"] = fz
    rname, Htag, _ = frozen["label"].split("|")
    H = int(Htag[1:])
    key = f"net{H}_d0"
    val = eval_candidate(p, rules[rname] & np.isfinite(p[key]), 2, key, frozen["label"])
    out["val"] = val
    passed = (val["net_mean"] or -9) > 0 and (val["p"] or 1) < 0.05 / len(grid) and (val["n"] or 0) >= 30
    out["val_gate"] = dict(rule="net>0 & p<0.05/|grid| & n>=30", passed=bool(passed),
                           alpha=float("%.3g" % (0.05 / len(grid))))
    if passed:
        oos = eval_candidate(p, rules[rname] & np.isfinite(p[key]), 3, key, frozen["label"])
        out["oos"] = oos
        adopt = (oos["net_mean"] or -9) > 0 and (oos["p"] or 1) < 0.05
        out["decision"] = "다음 세대 반영" if adopt else "기각(OOS 불일치)"
    else:
        out["decision"] = "기각(VAL 게이트 실패)"
    return out


def e2e_f06(P: dict) -> dict:
    """F06(거래대금만 급증) → 가설: 'ZVOL2.5에 가격반응(N2) 조건을 더하면 오신호가 준다'."""
    res = {}
    for mk in ("UP", "KR", "US"):
        p = P[mk]
        fd = pc.featdict(p)
        dev = (p["split"] == 1) & (~p["censored"])
        base = (fd["z_vol"] >= 2.5) & (fd["ret5"] * 100 >= 1.0)
        # 후보: ZVOL2.5 & N2 >= DEV 대조군 상위 10%(가격반응 충분)
        thr = np.nanquantile(fd["n2_price_per_turnover"][dev & (p["lab"] == 0)], 0.9)
        hyp = base & (fd["n2_price_per_turnover"] >= thr)
        d = dict(market=mk, threshold_dev_q90=round(float(thr), 5),
                 base_dev=eval_candidate(p, base, 1, "net60_d0", "ZVOL2.5"),
                 hyp_dev=eval_candidate(p, hyp, 1, "net60_d0", "ZVOL2.5+N2"),
                 base_val=eval_candidate(p, base, 2, "net60_d0", "ZVOL2.5"),
                 hyp_val=eval_candidate(p, hyp, 2, "net60_d0", "ZVOL2.5+N2"))
        gate = ((d["hyp_val"]["precision"] or 0) > (d["base_val"]["precision"] or 0)
                and (d["hyp_val"]["n"] or 0) >= 30)
        d["val_gate"] = dict(rule="VAL precision > 기준선 precision & n>=30", passed=bool(gate))
        if gate:
            d["base_oos"] = eval_candidate(p, base, 3, "net60_d0", "ZVOL2.5")
            d["hyp_oos"] = eval_candidate(p, hyp, 3, "net60_d0", "ZVOL2.5+N2")
            ok = ((d["hyp_oos"]["precision"] or 0) > (d["base_oos"]["precision"] or 0)
                  and (d["hyp_oos"]["net_mean"] or -9) > (d["base_oos"]["net_mean"] or -9))
            d["decision"] = "다음 세대 반영" if ok else "기각(OOS 불일치)"
        else:
            d["decision"] = "기각(VAL 게이트 실패)"
        d["frozen_hash"] = _hash(dict(mk=mk, thr=thr, rule="ZVOL2.5 & N2>=DEVq90"))
        res[mk] = d
    return res


def main() -> int:
    doc = dict(generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               version="failure_to_nextgen_e2e/1.0.0",
               A_classifier=classify_failures())
    P = {mk: pc.load_or_build(mk) for mk in ("UP", "KR", "US")}
    doc["B_F03"] = e2e_f03(P)
    doc["B_F06"] = e2e_f06(P)
    # 원장: 단계별 입력/출력/판정
    ledger = []
    for k in ("F03", "F06"):
        ledger.append(dict(stage=f"{k}:identify", input="classifier", output=doc["A_classifier"][
            "F03_거래비용초과" if k == "F03" else "F06_거래량만증가"], at=dt.datetime.now(KST).isoformat(timespec="seconds")))
    ledger.append(dict(stage="F03:hypothesis", input="F03 count>0", output=doc["B_F03"]["hypothesis"]))
    ledger.append(dict(stage="F03:design", input=doc["B_F03"]["design"], output=f"grid={len(doc['B_F03']['dev_grid'])}"))
    ledger.append(dict(stage="F03:frozen", input="DEV grid", output=doc["B_F03"].get("frozen")))
    ledger.append(dict(stage="F03:val", input="frozen", output=doc["B_F03"].get("val")))
    ledger.append(dict(stage="F03:oos", input="val pass" , output=doc["B_F03"].get("oos")))
    ledger.append(dict(stage="F03:decision", input="val/oos", output=doc["B_F03"].get("decision")))
    for mk, d in doc["B_F06"].items():
        ledger.append(dict(stage=f"F06:{mk}:decision", input=dict(thr=d["threshold_dev_q90"]),
                           output=d["decision"]))
    doc["ledger"] = ledger
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    with LOG.open("w", encoding="utf-8") as f:
        for row in ledger:
            f.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
    print(json.dumps({k: v for k, v in doc["B_F03"].items() if k in
                      ("frozen", "val", "val_gate", "oos", "decision")}, ensure_ascii=False, indent=1))
    for mk, d in doc["B_F06"].items():
        print(mk, d["decision"], "dev", d["base_dev"]["precision"], "→", d["hyp_dev"]["precision"],
              "val", d["base_val"]["precision"], "→", d["hyp_val"]["precision"],
              "oos", (d.get("base_oos") or {}).get("precision"), "→", (d.get("hyp_oos") or {}).get("precision"))
    print("saved", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
