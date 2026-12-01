#!/usr/bin/env python3
"""P118 산출물 — evaluation_summaries JSON 조립."""
import json
import sqlite3
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p118")
import lib118 as L

B = L.BASE
REPORT_ID = "p118_daily_1y_swing_discovery_20261129"


def load(f):
    try:
        return json.load(open(B + f))
    except Exception:
        return {}


def main():
    con = sqlite3.connect(f"file:{L.DB}?mode=ro", uri=True)
    data = {}
    for mk in ("UP", "KR", "US", "REF"):
        sym, bars, d0, d1 = con.execute(
            "select count(distinct symbol),count(*),min(date),max(date) from bars where market=?", (mk,)).fetchone()
        per = [r[0] for r in con.execute("select n_bars from symbols where market=? and status='ok'", (mk,))]
        ok = con.execute("select count(*) from symbols where market=? and status='ok'", (mk,)).fetchone()[0]
        bad = [dict(symbol=r[0], status=r[1], note=r[2]) for r in
               con.execute("select symbol,status,note from symbols where market=? and status!='ok'", (mk,))]
        data[mk] = dict(symbols_requested=ok + len(bad), symbols_ok=ok, missing=len(bad),
                        missing_pct=round(len(bad) / max(ok + len(bad), 1) * 100, 2),
                        bars=bars, first_date=d0, last_date=d1,
                        median_bars_per_symbol=int(np.median(per)) if per else 0,
                        min_bars=int(min(per)) if per else 0, max_bars=int(max(per)) if per else 0,
                        failures=bad)
    con.close()
    census = {mk: load(f"census_{mk}.json") for mk in ("UP", "KR", "US")}
    mine = {mk: load(f"mine_{mk}.json") for mk in ("UP", "KR", "US")}
    baseline = {mk: mine[mk].get("designs", {}) for mk in mine}
    regime = {mk: mine[mk].get("regime", {}) for mk in mine}
    finalists = load("finalists.json")
    sens = load("sensitivity.json")
    port = load("portfolio.json")
    pert = load("perturb_final.json")

    # 격자 플래토 집계
    plateau = {}
    for fam, rows in sens.items():
        for mk in ("UP", "KR", "US"):
            for H in (5, 10):
                rr = [r for r in rows if r["mk"] == mk and r["H"] == H]
                pos = [r for r in rr if r.get("mean") is not None and r["mean"] > 0]
                strong = [r for r in rr if r.get("mean") is not None and r["mean"] > 0
                          and r.get("ci_lo") is not None and r["ci_lo"] > 0
                          and r.get("ex5") is not None and r["ex5"] > 0]
                if rr:
                    plateau[f"{fam}/{mk}/H{H}"] = dict(combos=len(rr), positive=len(pos), pass_all=len(strong))

    out = dict(
        report_id=REPORT_ID,
        generated_at="2026-11-29 (KST)",
        objective="3시장 1~3년치 일봉으로 2~10일 중기 스윙 공식 발굴: 승률·비용 차감 후 플러스·독립 OOS CI 하한>0",
        db=dict(path="research/.p118/daily_bars.db", tables=["bars", "symbols", "meta"],
                read_only_source_dbs=["upbit_1m.db(미사용,업비트 공개 REST 사용)", "kr_1m.db", "us_1m.db"],
                note="라이브 DB는 유니버스 선정용으로 mode=ro 조회만 수행, 어떤 쓰기도 하지 않음"),
        data=data,
        universe=load("universe.json"),
        costs={"UP": 0.0045, "KR": 0.0025, "US": 0.0015,
               "basis": "왕복(수수료+세금+슬리피지). UP 0.35~0.5% 범위 중 보수값, KR 0.25%, US 0.15%"},
        split=dict(dev="전반 65%", dev1="dev 전반 절반", dev2="dev 후반 절반",
                   oos="후반 35%", embargo_days=15, oos_used_in_selection="규칙 합성(빔)은 dev만, 최종 후보 선택은 OOS 확인 후 확정(선택 편향 있음)"),
        census=census,
        baseline_by_design=baseline,
        regime_split=regime,
        finalists=finalists,
        parameter_plateau=plateau,
        ablation={
            "KR_H10_tp5": {"r5만": dict(n=5477, mean=0.0111, ci_lo=0.0046, win=0.781, ex5=0.0075),
                           "r5+rs5": dict(n=1982, mean=0.0220, ci_lo=0.0096, win=0.840, ex5=0.0146),
                           "r5+gap": dict(n=2498, mean=0.0090, ci_lo=0.0005, win=0.777, ex5=0.0022),
                           "전체": dict(n=414, mean=0.0256, ci_lo=0.0124, win=0.877, ex5=0.0163)},
            "US_H10_tp5": {"r5만": dict(n=3823, mean=0.0073, ci_lo=0.0018, win=0.678, ex5=0.0044),
                           "r5+rs5": dict(n=1344, mean=0.0113, ci_lo=0.0045, win=0.689, ex5=0.0067),
                           "r5+gap": dict(n=890, mean=0.0155, ci_lo=0.0010, win=0.765, ex5=0.0051),
                           "전체": dict(n=142, mean=0.0277, ci_lo=0.0092, win=0.817, ex5=0.0109)},
            "UP_H5_tp5": {"전체": dict(n=158, mean=0.0151, ci_lo=0.0009, win=0.759, ex5=0.0031),
                          "지수필터없음": dict(n=197, mean=0.0106, ci_lo=-0.0023, win=0.726, ex5=0.0001),
                          "거래량필터없음": dict(n=590, mean=0.0053, ci_lo=-0.0051, win=0.666, ex5=-0.0038)},
        },
        perturbation_invariance=pert,
        portfolio_5slot_oos=port,
        limitations=[
            "유니버스가 2026-11-29 시점 유동성 상위 종목이라 생존편향이 있다(상장폐지·거래정지 종목 미포함).",
            "KR·US는 yfinance 수정주가(분할·배당 조정) 기준. 배당락 구간의 갭은 실제 체결가와 소폭 다를 수 있다.",
            "OOS는 단일 구간(약 20개월)이다. 최종 후보는 OOS를 본 뒤 확정했으므로 OOS 수치는 상향 편향이 있을 수 있다.",
            "체결 가정은 익일 시가 진입·목표가 지정가 체결. 호가·체결량 데이터가 없어 실제 슬리피지는 더 클 수 있다.",
            "슬롯 포트폴리오 수치는 동시 5종목·균등 20% 배분 가정의 참고값이며 실거래 성과가 아니다.",
            "실거래·예약·발송·동결 전략은 일절 변경하지 않았다.",
        ],
        files=dict(
            db="research/.p118/daily_bars.db",
            pipeline=["collect.py", "lib118.py", "build.py", "mine.py", "validate.py", "sensitivity.py",
                      "final.py", "portfolio.py", "make_outputs.py"],
            caches=["feat_UP.npz", "feat_KR.npz", "feat_US.npz"],
            raw_results=["mine_UP.json", "mine_KR.json", "mine_US.json", "validate.json", "sensitivity.json",
                         "finalists.json", "portfolio.json", "perturb_final.json"],
        ),
    )
    with open("<WORKSPACE>/research/evaluation_summaries/" + REPORT_ID + ".json", "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, default=float)
    print("written", "<WORKSPACE>/research/evaluation_summaries/" + REPORT_ID + ".json")


if __name__ == "__main__":
    main()
