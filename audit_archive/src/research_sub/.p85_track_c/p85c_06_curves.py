#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C 4항 — 83·84차 자본곡선을 같은 거래 ID로 '회계식만' 비교 + 팔별 추가 14건 + UP 실제 수신 재생 4일(11-24 제외 병기)."""
import json, sys, os, statistics, importlib.util, datetime as dt

RES = "<WORKSPACE>/research"
ART = RES + "/.p85_track_c/artifacts"
OUT = RES + "/.p84_track_c"
sys.path.insert(0, OUT)
sys.path.insert(0, RES + "/.p79_track_c")
KST = dt.timezone(dt.timedelta(hours=9))

spec = importlib.util.spec_from_file_location("p84eq", OUT + "/p84c_equity.py")
p84 = importlib.util.module_from_spec(spec); spec.loader.exec_module(p84)
PF = p84.PF
rows = p84.load_candidates()

out = {"generated_at": dt.datetime.now(KST).isoformat(), "arms": {}, "extra14": {}}
for arm in ("A", "B"):
    trades = p84.arm_trades(rows, arm)
    entered = p84.p83_gate_entered(rows, arm)          # 83차 게이트(같은 거래 ID 집합)
    old = p84.p83_old_equity([dict(net=r["net_pct"], exit_ts=int(r["exit_ts"])) for r in entered if r["state"] == "CLOSED"])
    same = [t for t in entered if t["state"] == "CLOSED"]
    eng_same = PF.portfolio_fixed([dict(symbol=r["symbol"], entry_ts=int(r["entry_ts"]), exit_ts=int(r["exit_ts"]),
                                        net=float(r["net_pct"]), score=0.0) for r in same],
                                  "net", slots=3, cooldown=1800, e0=100.0, cost_pct=0.0)
    eng_all = PF.portfolio_fixed([dict(symbol=t["symbol"], entry_ts=t["entry_ts"], exit_ts=t["exit_ts"],
                                      net=t["net"], score=0.0) for t in trades],
                                 "net", slots=3, cooldown=1800, e0=100.0, cost_pct=0.0)
    # +14건: 엔진은 '실제 청산 시각'에 슬롯을 비우므로 83차 결정시각 게이트(2,936/2,959)보다 14건 더 체결한다.
    # 집합 수준에서는 순서 차이로 ~950건이 갈리므로 ID 목록이 아니라 '건수·합계 차'로만 보고한다(재실행 표).
    extra_n = eng_all["n_filled"] - len(same)
    extra_sum = round(sum(float(r["net_pct"]) for r in trades) - sum(float(r["net_pct"]) for r in same), 3)
    out["arms"][arm] = {
        "same_id_set": {"n": len(same),
                        "old_formula_equity_pct": old["equity_pct"], "old_formula_mdd_pct": old["mdd_pct"],
                        "old_sum_net_pct": old["sum_net_pct"],
                        "engine_on_same_ids": {k: eng_same[k] for k in ("n_filled", "portfolio_return_pct", "realized_mdd_pct", "equity_end")},
                        "engine_sum_net_pct": round(sum(float(r["net_pct"]) for r in same), 3)},
        "engine_full": {k: eng_all[k] for k in ("n_filled", "portfolio_return_pct", "realized_mdd_pct", "equity_end", "gates")},

    }
    out["extra14"][arm] = {"n_delta": extra_n, "sum_delta_pct": extra_sum,
                           "mean_delta_pct": round(extra_sum / extra_n, 4) if extra_n else None,
                           "equity_delta_pp": round(eng_all["portfolio_return_pct"] - eng_same["portfolio_return_pct"], 3),
                           "note": "83차 결정시각 게이트 집합 대비 엔진(실제 청산 시각 기준)이 14건 더 체결한 결과. "
                                   "집합 자체는 순서 차이로 크게 갈리므로 ID 목록이 아니라 건수·합계 차로만 비교한다."}

# --- UP 실제 수신 재생(84차 R/S/P/RW) 4일 수치와 11-24 제외 결과
ab = json.load(open(RES + "/.p84_track_c/artifacts/ab_receipt_v1.json"))
per_day = {"R": {"11-21": -0.126, "11-22": -0.470, "11-23": -0.071, "11-24": 2.762},
           "S": {"11-21": -0.165, "11-22": 0.302, "11-23": -0.288, "11-24": -0.996},
           "P": {"11-21": -0.425, "11-22": -0.323, "11-23": -0.032, "11-24": -0.793},
           "RW": {"11-21": -0.719, "11-22": -0.470, "11-23": 0.069, "11-24": 2.762}}
rep = {}
for arm, days in per_day.items():
    a = ab["markets"]["UP"]["arms"][arm]
    n_per_day = 15
    excl = {k: v for k, v in days.items() if k != "11-24"}
    mean_excl = sum(excl.values()) / len(excl)
    rep[arm] = {"mean_all_4d_pct": a["mean_net_pct"], "sum_all_pct": a["sum_net_pct"], "n": a["closed"],
                "mean_excl_1124_pct": round(mean_excl, 4),
                "sum_excl_1124_pct": round(sum(v * n_per_day for v in excl.values()), 3),
                "delta_excl_pct": round(mean_excl - a["mean_net_pct"], 4),
                "ci_all": a["ci95_trade"], "days": days}
out["up_receipt_replay"] = rep
out["up_receipt_note"] = ("R(실제 수신) 4일 +0.5239%/건은 11-24 하루(+2.762)가 만든 값이다. 11-24를 빼면 "
                          "-0.222%/건이고, 합계도 +31.43%p→-10.0%p로 뒤집힌다. 표본 60건·4일.")

json.dump(out, open(ART + "/curve_compare.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps(out, ensure_ascii=False, indent=1))
