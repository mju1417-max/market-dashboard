#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p101 — 산출물 조립: 백데이터 JSON."""
from __future__ import annotations

import glob
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
OUT_JSON = "<WORKSPACE>/research/evaluation_summaries/p101_multitf_liquidity_session_20261128.json"


def j(name):
    p = os.path.join(HERE, name)
    return json.load(open(p)) if os.path.exists(p) else None


RULES = {"UP90": [("rng60", ">", 6.9488), ("vol15", ">", 0.87118)],
         "KR": [("rng15", ">", 3.1127), ("rng5", ">", 2.8688)],
         "US": [("rng60", ">", 8.8033)]}


def rule_unbiased(mkt):
    import numpy as np
    z = np.load(os.path.join(HERE, f"panelu_{mkt}.npz"), allow_pickle=True)
    names = [str(x) for x in z["names"]]
    X, day = z["X"], z["day"]
    mfe, ret = z["mfe60"], z["ret60"]
    cost = 0.2999 if mkt == "KR" else 0.1999
    ds = np.unique(day)
    is_end, oos = ds[int(len(ds) * 0.55) - 1], ds[int(len(ds) * 0.70)]
    mask = np.ones(len(day), bool)
    for f, op, th in RULES[mkt]:
        k = names.index(f)
        mask &= (X[:, k] > th) if op == ">" else (X[:, k] <= th)
    out = {}
    for nm, sl in (("IS", day <= is_end), ("OOS", day >= oos)):
        s = mask & sl
        if s.sum() < 5:
            continue
        out[nm] = dict(n=int(s.sum()), event_rate=round(float((mfe[s] >= 5 + cost).mean()), 4),
                       net=round(float(ret[s].mean()) - cost, 3),
                       win=round(float((ret[s] - cost > 0).mean()), 4))
    out["base_OOS"] = round(float((mfe[day >= oos] >= 5 + cost).mean()), 5)
    return out


def main():
    mk = {}
    for m in ("UP90", "KR", "US"):
        cen = j(f"cmp_{m}.json") or {}
        an = j(f"analysis_{m}.json") or {}
        anu = j(f"analysisu_{m}.json") or {}
        pa = j(f"path_{m}_big.json") or {}
        mk[m] = dict(
            data=dict(days=cen.get("days"), symbols=cen.get("symbols"), nslot=cen.get("nslot"),
                      day_first=cen.get("day_first"), day_last=cen.get("day_last"),
                      valid_rows=cen.get("valid_rows"), valid_frac=cen.get("valid_frac")),
            census={k: cen.get(k) for k in ("events", "event_rate", "onsets", "onsets_per_day",
                                            "quiet_share", "quiet_events", "quiet_onset",
                                            "quiet_event_rate", "hot_event_rate",
                                            "ev10", "ev240_5", "ev240_10",
                                            "event_rate_by_ret60", "by_session",
                                            "session_event_rate", "top_symbols")},
            presurge_compare=cen.get("rows"),
            univariate_event=an.get("uni"),
            tree=an.get("tree"),
            tree_unbiased=rule_unbiased(m),
            gbm_event=an.get("gbm"),
            direction=anu.get("targets"),
            univariate_return=anu.get("uni"),
            path_tpsl=pa.get("tpsl"),
            path_by_session=pa.get("by_session"),
        )
    doc = dict(
        title="P101 데이터 우선 급등 역추적 — 1분봉에서 실제 폭발 사건을 먼저 뽑고 직전 상태를 역추적",
        date_kst="2026-11-28",
        author="피클 (사용자님 지시 — 트랙2, 데이터우선 전환)",
        verdict="REJECT(진입 타이밍 매수 규칙으로 채택 불가) + 조건부 발견 2건(사건 예측력·세션 집중)",
        method=dict(
            label="진입 e=t+5 이후 첫 체결봉, 지평 60/240분, mfe=max(high[e+1..e+H])/P[e]-1",
            label_rule="L= mfe ≥ 5% + 왕복비용 (UP/US 5.1999, KR 5.2999) — 비용 차감 후 +5%",
            onset="라벨 True 구간의 첫 분(이미 급등 진행 중인 뒤쪽 분은 학습·평가 제외)",
            features=48,
            sampling="사건 과표집 패널(양성 전수 + 음성 25만 표집, 가중) + 균등 10% 패널(가중 10) — PnL 추정은 균등표본",
            split="시간순 IS(앞 55%) → 15% 간격 → OOS(뒤 30%), 일블록 부트스트랩 95% CI",
            cost="왕복 UP/US 0.1999%p, KR 0.2999%p (p98 규약)",
            data_filter="초반 3일 체결률 50% 이상 종목만(유동성·연속성), 유동성 상위 풀",
            lookahead_check="전일/당일 전체 최고가·당일 전체 거래대금을 쓰던 특성 2개를 러닝 값으로 교체(적발 후 재계산)",
            compute="Python 단독(추가 AI 호출 0), 읽기전용 격자만 사용, 운영 파일·원장·예약 무접촉",
        ),
        markets=mk,
        scripts=dict(dir="research/.p101mj/",
                     files=["p101_core.py", "p101_panel.py", "p101_analyze.py",
                            "p101_analyze2.py", "p101_path.py", "p101_census.py"]),
    )
    os.makedirs(os.path.dirname(OUT_JSON), exist_ok=True)
    json.dump(doc, open(OUT_JSON, "w"), ensure_ascii=False, indent=1)
    print("saved", OUT_JSON, round(os.path.getsize(OUT_JSON) / 1024), "KB")
    for m in mk:
        c = mk[m]["census"]
        print(m, "events", c["events"], "onsets", c["onsets"], "gbm", (mk[m]["gbm_event"] or {}).get("auc_oos"),
              "path", list((mk[m]["path_tpsl"] or {}).keys())[:2])


if __name__ == "__main__":
    main()
