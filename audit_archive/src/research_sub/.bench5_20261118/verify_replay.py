#!/usr/bin/env python3
"""리플레이 검증 — (a) 벡터화 규칙 vs forward_tracker 실제 평가기 판정 대조
                  (b) 규칙의 '우연 기대치' 대비 실제 사전 포착률
읽기 전용.
"""
import json
import random
import statistics
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research")
sys.path.insert(0, str(Path(__file__).resolve().parent))

import replay_rules as R
from forward_tracker import eval_s1, eval_s3, eval_upbit_gen2, eval_upbit_gen3

HERE = Path(__file__).resolve().parent
KST = timezone(timedelta(hours=9))
random.seed(20261118)


def as_bars(a):
    return [(int(t), float(o), float(h), float(l), float(c), float(v), float(tp))
            for t, o, h, l, c, v, tp in zip(a["ts"], a["o"], a["h"], a["l"], a["c"], a["v"], a["tp"])]


def selfcheck(mkt, rule, fn, n_syms=4):
    """무작위 종목에서 벡터화 판정 vs 실제 평가기 판정이 같은가."""
    arrs = R.load_market_all(mkt)
    def dense_n(s):
        a = arrs[s]
        n = len(a["ts"])
        return int(np.count_nonzero((a["ts"][60:] - a["ts"][:-60]) == 3600)) if n > 61 else 0
    cand = sorted(arrs, key=dense_n, reverse=True)[:40]
    cand = [s for s in cand if dense_n(s) >= 60]
    random.shuffle(cand)
    syms = cand
    tested = 0
    mism = []
    hit_v = hit_f = 0
    for sym in syms[:n_syms]:
        a = arrs[sym]
        bars = as_bars(a)
        idx, _ = R.rule_mask(rule, a)
        vset = set(int(a["ts"][i]) for i in idx)
        fset = set()
        ts_arr = a["ts"]
        dense_idx = [i for i in range(60, len(ts_arr)) if ts_arr[i] - ts_arr[i - 60] == 3600]
        for i in dense_idx:
            m = fn(bars, i, {} if rule != "GEN3" else {})
            tested += 1
            if m:
                fset.add(bars[i][0])
        hit_v += len(vset)
        hit_f += len(fset)
        if vset != fset:
            mism.append({"symbol": sym, "vector_only": sorted(vset - fset)[:3],
                         "func_only": sorted(fset - vset)[:3],
                         "n_vec": len(vset), "n_func": len(fset)})
    return {"market": mkt, "rule": rule, "symbols_tested": min(n_syms, len(syms)),
            "bars_tested": tested, "vector_hits": hit_v, "func_hits": hit_f,
            "mismatch_symbols": len(mism), "mismatch_samples": mism[:2]}


def base_rate():
    """규칙의 우연 기대치 = Σ(사건) L × (그 종목 규칙 신호 수 / 그 종목의 판정가능 봉 수)."""
    res = json.loads((HERE / "replay_results.json").read_text(encoding="utf-8"))
    out = {}
    for mkt in ("upbit", "kr", "us"):
        arrs = R.load_market_all(mkt)
        dense_bars = {}
        for s, a in arrs.items():
            n = len(a["ts"])
            dense_bars[s] = int(np.count_nonzero((a["ts"][60:] - a["ts"][:-60]) == 3600)) if n > 61 else 0
        ev = json.loads((HERE / ("events_%s.json" % mkt)).read_text(encoding="utf-8"))
        ev = [e for e in ev if not e["noise"] and e["kind"] == "intraday"]
        # 판정가능 사건(직전 15분 결측 없음)
        judged = []
        for e in ev:
            a = arrs.get(e["symbol"])
            if a is None or len(a["ts"]) < 16:
                continue
            ts = a["ts"]; look = int(e["ts_epoch"])
            if not (ts[0] <= look <= ts[-1] + 60):
                continue
            j = int(np.searchsorted(ts, look - 60, side="right")) - 1
            if j < 15:
                continue
            pre = [int(x) for x in ts[j - 14:j + 1]]
            if len(pre) == 15 and max(pre) == look - 60 and max(pre) - min(pre) == 840:
                judged.append(e)
        out[mkt] = {"judged": len(judged), "dense_bars_total": sum(dense_bars.values())}
        # 트랙별 신호 수는 replay_results 의 by-symbol 정보가 없으므로 재계산
        for tr, cfg in R.TRACKS.items():
            if cfg["mkt"] != mkt:
                continue
            per_sym = {}
            for s, a in arrs.items():
                sg = R.signals_for(a, cfg["rule"], cfg["liq_min"], cfg["session"], s)
                act = [x for x in sg if x["actionable"]]
                if act:
                    per_sym[s] = len(act)
            exp = {5: 0.0, 10: 0.0, 15: 0.0}
            for e in judged:
                n = per_sym.get(e["symbol"], 0)
                d = dense_bars.get(e["symbol"], 0)
                if not n or not d:
                    continue
                for L in (5, 10, 15):
                    exp[L] += L * n / d
            out[mkt][tr] = {"signals": sum(per_sym.values()),
                            "expected_chance_hits": {str(k): round(v, 2) for k, v in exp.items()}}
        del arrs
    (HERE / "base_rate.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    return out


if __name__ == "__main__":
    if "--base-rate" in sys.argv:
        print(json.dumps(base_rate(), ensure_ascii=False, indent=1))
    else:
        out = [selfcheck("upbit", "S1", eval_s1, 3), selfcheck("upbit", "GEN2", eval_upbit_gen2, 3),
               selfcheck("upbit", "GEN3", eval_upbit_gen3, 3),
               selfcheck("kr", "S3", eval_s3, 3), selfcheck("us", "S3", eval_s3, 3)]
        print(json.dumps(out, ensure_ascii=False, indent=1))
        (HERE / "selfcheck.json").write_text(json.dumps(out, ensure_ascii=False, indent=1),
                                            encoding="utf-8")
