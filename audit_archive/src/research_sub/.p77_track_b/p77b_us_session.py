#!/usr/bin/env python3
"""P77 트랙B 4단계 — 미국 정규장 모델 vs 확장시간(프리마켓 포함) 모델 비교.

비교 설계(동일 표본·동일 비용):
  · 모델 R(정규장): 특징 이력을 '정규장 봉'만으로 산출(09:30부터 240분), 판단·진입도 정규장 안에서만.
  · 모델 E(확장):  특징 이력에 프리마켓(04:00~09:30)을 포함, 판단은 프리마켓+정규장.
  → 두 모델 모두 같은 봉에서 판단하므로 '프리마켓 정보가 특징을 바꾸는 효과'와
     '프리마켓에서 거래를 허용하는 효과'를 분리한다.
산출물: out/us_session_compare.json
"""
import json
import os
import sys
import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p77b_common import PATTERNS, BASELINES, HIT_GRID
from p77b_strategy import simulate, boot_ci, RULES

OUT = "<WORKSPACE>/research/.p77_track_b/out"
ET_OFF = -5 * 3600


def session_of(ts):
    m = (ts + ET_OFF) // 60 % 1440
    return np.where(m < 570, "pre", np.where(m < 960, "regular", "post"))


def load(tag):
    df = pl.read_parquet(f"{OUT}/signals_{tag}.parquet").to_dicts()
    base = json.load(open(f"{OUT}/baseline_{tag}.json"))
    cost = base["cost_pct"]
    for r in df:
        for rule in RULES:
            v = r.get(rule)
            r[rule + "_net"] = None if v is None else round(v - cost, 4)
    return df, base, cost


def stats(rows, rule="x2_tp2_sl1.5_h120_net"):
    v = np.array([r[rule] for r in rows if r.get(rule) is not None and np.isfinite(r[rule])], float)
    if len(v) == 0:
        return dict(n=0)
    lo, hi = boot_ci(v)
    return dict(n=int(len(v)), mean_net=round(float(v.mean()), 4), win=round(float((v > 0).mean()), 4),
                ci=[lo, hi], top5_ex=round(float(np.sort(v)[:-5].mean()), 4) if len(v) > 5 else None,
                median=round(float(np.median(v)), 4))


def main():
    reg, breg, cost = load("US_regular")
    ext, bext, _ = load("US_extended")
    for r in reg:
        r["sess"] = str(session_of(np.array([r["ts"]]))[0])
    for r in ext:
        r["sess"] = str(session_of(np.array([r["ts"]]))[0])

    out = dict(cost_pct=cost, split_date=breg["split_date"],
               universe=dict(
                   regular="정규장(09:30-16:00 ET) 봉만으로 240분 이력 산출, 유동성 바닥 60분 $100k·가격 $1",
                   extended="프리마켓(04:00-09:30)+정규장 봉으로 이력 산출, 판단·진입은 프리마켓부터 허용",
                   note="두 모델의 유니버스 바닥은 동일. 차이는 '프리마켓 봉을 이력/거래에 포함하는가'뿐."),
               baseline_regular={t["horizon"]: 1 for t in []})
    # 세션별 기저확률(확장 스캔 표본)
    smp = np.load(f"{OUT}/sample_US_extended.npz")
    meta = smp["meta"]
    sess = session_of(meta[:, 0].astype(np.int64))
    base_tbl = {}
    for s in ("pre", "regular", "post"):
        m = sess == s
        if m.sum() == 0:
            continue
        base_tbl[s] = dict(n=int(m.sum()),
                           p_g1_30=round(float((meta[m, 1] >= 1).mean()), 5),
                           p_g2_60=round(float((meta[m, 2] >= 2).mean()), 5),
                           p_g5_120=round(float((meta[m, 3] >= 5).mean()), 5))
    out["baseline_by_session"] = base_tbl

    # 급등 사건 세션 분포
    sur = pl.read_parquet(f"{OUT}/surges_US_extended.parquet").to_dicts()
    ss = session_of(np.array([r["ts"] for r in sur], dtype=np.int64))
    out["surges_by_session"] = {s: int((ss == s).sum()) for s in ("pre", "regular", "post")}

    # 동일 규칙·동일 시간대(정규장)에서 특징 이력만 다른 비교
    out["same_time_regular_compare"] = {}
    for p in PATTERNS + BASELINES:
        a = [r for r in reg if r["pattern"] == p]
        b = [r for r in ext if r["pattern"] == p and r["sess"] == "regular"]
        if not a and not b:
            continue
        out["same_time_regular_compare"][p] = dict(model_regular=stats(a), model_extended=stats(b),
                                                   n_regular=len(a), n_extended=len(b))
    # 프리마켓 거래 허용 효과
    out["by_session"] = {}
    for s in ("pre", "regular"):
        out["by_session"][s] = {}
        for p in PATTERNS + BASELINES:
            rows = [r for r in ext if r["pattern"] == p and r["sess"] == s]
            if rows:
                out["by_session"][s][p] = stats(rows)

    # 전략 수준 비교(3슬롯 포트폴리오)
    def port(rows, rule="x2_tp2_sl1.5_h120"):
        tr = []
        for r in rows:
            d = dict(symbol=r["symbol"], ts=r["ts"], score=0.0, is_train=r["is_train"])
            for k in RULES:
                v = r.get(k)
                d[k] = None if v is None else float(v) - cost
            tr.append(d)
        return dict(all=simulate(tr, rule, off=ET_OFF),
                    oos=simulate([x for x in tr if not x["is_train"]], rule, off=ET_OFF),
                    train=simulate([x for x in tr if x["is_train"]], rule, off=ET_OFF))

    pats = set(PATTERNS)
    out["strategy"] = dict(
        regular_only_model_R=port([r for r in reg if r["pattern"] in pats]),
        extended_all=port([r for r in ext if r["pattern"] in pats]),
        extended_regular_hours_only=port([r for r in ext if r["pattern"] in pats and r["sess"] == "regular"]),
        extended_premarket_only=port([r for r in ext if r["pattern"] in pats and r["sess"] == "pre"]),
    )
    json.dump(out, open(f"{OUT}/us_session_compare.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ("baseline_by_session", "surges_by_session")}, ensure_ascii=False, indent=1))
    for k, v in out["strategy"].items():
        print(k, "all", v["all"].get("n_filled"), v["all"].get("mean_net"), "oos", v["oos"].get("n_filled"),
              v["oos"].get("mean_net"))
    print("same-time:")
    for p, v in out["same_time_regular_compare"].items():
        print(" ", p, v["model_regular"], "|E|", v["model_extended"])


if __name__ == "__main__":
    main()
