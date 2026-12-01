#!/usr/bin/env python3
"""P117 — 산출 JSON 조립(모든 수치 원장)."""
import numpy as np, json, glob, sys
sys.path.insert(0, "<WORKSPACE>/research/.p117")

PRE = "<WORKSPACE>/research/.p117/"
OUT = "<WORKSPACE>/research/evaluation_summaries/p117_global_strategies_and_ml_benchmark_20261129.json"
MKTS = ["UP", "KR", "US"]

main = json.load(open(PRE + "table.json"))
t120 = json.load(open(PRE + "table_120.json"))
inv = json.load(open(PRE + "invariance.json"))
res = {m: json.load(open(PRE + f"{m.lower()}_result.json")) for m in MKTS}
res120 = {m: json.load(open(PRE + f"{m.lower()}_result_120.json")) for m in MKTS}
sweep = {m: json.load(open(PRE + f"{m.lower()}_devsweep.json")) for m in MKTS}
mlmeta = {}
for f in glob.glob(PRE + "*_*_meta.json"):
    j = json.load(open(f))
    mlmeta[f"{j['market']}_{j['model']}"] = j

methods = {
    "data": {
        "bars": {"UP": 1143168, "KR": 7724845, "US": 7875529},
        "decisions": {"UP": 86081, "KR": 698389, "US": 854257},
        "symbols": {"UP": 64, "KR": 915, "US": 997},
        "windows": "KR 09:00-15:30 KST, US 14:30-21:00 UTC(정규장만), UP 24/7(KST 일)",
        "contiguity": "연속봉 간격 ≤60초(KR/US), ≤120초(UP). 60봉 룩백 + 120봉 청산이 가능한 구간만",
        "tradable_filter": "KR ≥1,000원, US ≥$1, UP ≥10원, 진입봉 거래량>0",
    },
    "protocol": {
        "decision": "봉 t 종가 확정", "entry": "t+1 시가", "exit_window": "t+1..t+240(경로 없으면 평탄연장·trunc240 표시)",
        "exits": "TP{4,5,6}×SL{없음,3,4}×보유{120,240} + TRAIL{2,3}×보유{120,240} = 16규격(동시터치=손절 우선)",
        "cost": {"UP": 0.416, "KR": 0.25, "US": 0.15, "sensitivity": {"UP": [0.326, 0.506], "KR": [0.15, 0.40], "US": [0.10, 0.25]}},
        "dedup": "같은 종목 2시간 이내 판단 = 1 에피소드(1베팅)",
        "stat": "에피소드/일 블록 부트스트랩 95%(2000회), 상위3·상위5·상위5일 제외",
        "execution": "3슬롯 FIFO, 일 10건 예산, 종목 30분 쿨다운, 보유=선택 청산",
        "benchmark": "같은 분(minute) 전 종목 동일청산 평균 대비 초과(시장 드리프트 제거)",
        "selection": "기법별 파라미터·청산은 dev에서만 선택(최고 1개), OOS는 1회 평가",
    },
}

out = {"title": "P117 세계 투자기법 10종 + 학습 AI 3종 3시장 동일규격 비교",
       "date": "2026-11-29", "generated_by": "P117",
       "methods": methods,
       "market_tables": main["markets"],
       "ranking_main": main["ranking"],
       "ranking_fixed120": t120["ranking"],
       "baseline": main["baseline"],
       "ml_auc": mlmeta,
       "invariance": inv,
       "dev_sweep_best": {m: sweep[m][:12] for m in MKTS},
       "per_market_detail": {}}
for m in MKTS:
    out["per_market_detail"][m] = {
        "strategies": [{"group": s["group"], "variant": s["name"], "params": s["params"],
                        "dev": s["dev"], "trials": s["trials"],
                        "oos_sig": s["oos"]["sig"], "oos_ep": s["oos"]["ep"],
                        "oos_ex_ep": s["oos"]["ex_ep"], "oos_fifo": s["oos"]["fifo"],
                        "hit5": s["oos"]["hit5"]} for s in res[m]["strategies"]],
        "baseline": res[m].get("baseline", {}).get("oos"),
    }
out["summary"] = {
    "verdict": "CI 하한>0 기법 3건(⑥·⑪·⑧), 그러나 상위5일 제외와 3슬롯 FIFO를 동시에 통과한 기법 0건 → Shadow 규격 없음",
    "best": "⑥ 2차 모멘텀 가속 OOS +0.299%/건(CI +0.140~+0.449, n=1,176) — 상위5일 제외 −1.333",
    "dev_to_oos": "선택된 39개(13기법×3시장) 구성의 dev 평균 +0.536 vs OOS −0.102, 상관 −0.08",
    "ml": "OOS AUC UP 0.770/0.806, KR 0.839/0.867, US 0.840/0.897(MLP/HGB) — 예측은 되나 수익은 안 됨",
    "invariance": "전 시장 PASS(특징 최대상대오차 5e-8, 라벨 불일치 0, 미래봉 ×3 교란 120/120 불변). 시험 중 RSI14 한 봉 미래참조 발견·수정 후 전면 재빌드",
}
json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
print("wrote", OUT, len(json.dumps(out, ensure_ascii=False)) // 1024, "KB")
