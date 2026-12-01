#!/usr/bin/env python3
"""P119 — evaluation_summaries JSON 조립(보고서 기계판독본)."""
import json
import sqlite3

import numpy as np

import lib119 as L
from final import episodes, exec_filter, rule_mask, split

BASE = L.BASE

FINAL_IDS = {
    "KR": [("KR_INDEXDIP_RANGE", "idx_r24<=-0.035364 & rng24>=0.21448", 72, 10),
           ("KR_INDEXDIP_MA", "idx_r24<=-0.035364 & ma24_120<=-0.089345", 72, 10),
           ("KR_INDEXDIP_PULL", "idx_r24<=-0.035364 & hh24<=-0.12355", 72, 10),
           ("KR_BREAK_VR25", "hh120>=-0.005 & vr6_24>=2.5", 72, 10),
           ("KR_PARAB_H72", "rng24>=0.21448 & hh24>=-0.0046083", 72, 10)],
    "US": [("US_INDEXDD_PULL", "idx_dd20<=-0.051402 & r24<=-0.067287", 72, 10),
           ("US_IDXR120_PULL", "idx_r120<=-0.054815 & c_ma24<=-0.024575", 72, 10)],
    "UP": [("UP_IDXDIP_MA", "idx_r24<=-0.030648 & c_ma24<=-0.039075", 72, 10),
           ("UP_DROP8_GAP", "r24<=-0.08 & d_gap>=0.003", 72, 10)],
}


def activity(market):
    con = sqlite3.connect(f"file:{L.DB}?mode=ro", uri=True)
    d = L.load(market, "1h", con)
    con.close()
    z = np.load(f"{BASE}feat_{market}.npz", mmap_mode="r")
    F = np.asarray(z["F"]); ts = np.asarray(z["ts"]); sym = np.asarray(z["sym"])
    valid = np.asarray(z["valid"], bool)
    sp = split(ts)
    out = {}
    for cid, rule, H, TP in FINAL_IDS[market]:
        m = rule_mask(F, rule)
        row = {}
        for nm in ("dev", "oos"):
            idx = episodes(exec_filter(np.flatnonzero(m & sp[nm] & valid), d), sym, ts, H)
            net, _, _ = L.exact(idx, d, H, TP, None, L.COST[market])
            row[nm] = dict(episodes=int(len(idx)), distinct_days=int(len(np.unique(ts[idx] // 86400))),
                           per_day=float(len(idx) / max(len(np.unique(ts[idx] // 86400)), 1)),
                           mean=float(np.nanmean(net)) if len(net) else None,
                           median=float(np.nanmedian(net)) if len(net) else None)
        out[cid] = row
    return out


def main():
    f = json.load(open(f"{BASE}finalists.json"))
    out = dict(
        p="P119", date="2026-11-29", title="3시장 장기 분위·시간봉 15m/1h/4h 수집 및 데이·스윙(6~72h) 공식 역추출",
        data=dict(db=f"{BASE}bars.db", total_bars=int(sum(json.load(open(f"{BASE}build_{m}.json"))["n"]
                                                           for m in ("UP", "KR", "US"))),
                  markets={m: json.load(open(f"{BASE}build_{m}.json")) for m in ("UP", "KR", "US")},
                  coverage_notes=[
                      "UP 1h: 24시간거래대금 상위 135마켓, 종목당 중앙 10,061봉(최장 15,000봉≈625일), 최장 2025-02-15~2026-11-29",
                      "UP 4h: 상위 150마켓, 종목당 최대 6,000봉(≈1,000일), 2024-03-03~2026-11-29",
                      "UP 15m: 상위 28마켓 90일(수집 중단·부분) — 체결 재생용",
                      "KR 1h: 유동성 상위 281종목, 종목당 중앙 4,188봉(3년), 2023-11-28~2026-11-27",
                      "US 1h: 유동성 상위 293종목, 중앙 4,944봉(2.9년), 2024-01-02~2026-11-27",
                      "KR/US 15m: 각 300/299종목 60일(2026-09-01~11-27)",
                      "실패: KR 19종목(신규상장·야후 미제공), US 7종목(ALAB·ANT·BRK.B·GEV·NBIS·RBRK·VIK — 상장 2년 미만·티커 표기차)"],
                  failures={"KR_1h": 19, "US_1h": 7, "US_15m": 1}),
        method=dict(split="시간순 65% 개발 / 뒤 35% OOS, 72h 엠바고",
                    split_points={m: json.load(open(f"{BASE}mine_{m}.json"))["split"] for m in ("UP", "KR", "US")},
                    horizon="보유 지평은 벽시계 6/12/24/48/72시간, 청산은 그 시간 안의 봉에서만",
                    entry="신호봉 다음 봉 시가(체결필터: 다음 시가 갭>+5% 제외, 진입봉 가격고정(시=고=저) 제외, 거래량<신호봉20% 제외, 신호봉 +25%↑ 제외)",
                    cost={"UP": 0.0045, "KR": 0.0025, "US": 0.0015},
                    exits="목표 +3/5/8/10%, 손절 없음/3/5%, 만기 H시간",
                    gates=["비용차감 평균>0 (OOS 에피소드 중복제거)", "일(UTC) 블록 95% CI 하한>0",
                           "상위 5일 제외 후 평균>0", "5슬롯 FIFO 포트폴리오 OOS 순수익>0",
                           "미래봉 절단·교란 불변성 PASS"],
                    rules_searched={m: dict(single=json.load(open(f"{BASE}mine_{m}.json"))["rules"]["n_single"],
                                            pair=json.load(open(f"{BASE}mine_{m}.json"))["rules"]["n_pair"],
                                            strat_grid=len(json.load(open(f"{BASE}mine_{m}.json"))["strat"]))
                                    for m in ("UP", "KR", "US")}),
        census={m: json.load(open(f"{BASE}mine_{m}.json"))["census"] for m in ("UP", "KR", "US")},
        feature_scan={m: json.load(open(f"{BASE}mine_{m}.json"))["feature_scan"][:12] for m in ("UP", "KR", "US")},
        invariance={m: json.load(open(f"{BASE}invariance_{m}.json")) for m in ("UP", "KR", "US")},
        replay_15m=json.load(open(f"{BASE}replay15m.json")),
        activity={m: activity(m) for m in ("UP", "KR", "US")},
        finalists=f,
        correction_log=["1차 계산에서 일 블록 부트스트랩 블록 단위를 시각(시간)으로 잡은 버그 발견·수정 → US 후보 및 KR 변이 2개 탈락, 아래 수치는 수정 후 값"],
        caveats=["KR 주력: 개발 구간(신호일 19·15일)은 상위5일 제외 시 -0.64%/-0.98%로 음수, OOS(83일)만 +0.85%로 버팀",
                 "KR 돌파·파라볼릭: 개발 전반부 음수(-0.93%/-0.30%) — 전진검증 후보",
                 "US: 일블록 CI 0 포함(신호일 9일), UP: 전 후보 기각",
                 "생존편향(현재 거래대금 상위 유니버스), 단일 OOS 35% 구간, 1h 시가 체결 가정"],
        conclusion=dict(
            UP="통과 0건. 최선 후보도 OOS +0.8%·CI 0 포함·상위5일 제외 음수.",
            KR="게이트 통과 3건: ①시장 급락+레인지(+2.02%, 일블록 CI +0.48~+3.38, 신호일 83, 초과 +0.53) ②120봉 돌파+거래량(+2.37%, CI +0.57~+4.08, 초과 +2.51, dev1 음수) ③파라볼릭(+1.36%, CI +0.18~+2.46, 초과 +0.86, dev1 음수).",
            US="일블록 CI에서 탈락. 지수 조정 중 급락 매수는 OOS +2.87%·초과 +1.99%이나 신호일이 9일(2개 국면)뿐이라 CI −1.16~+6.15%, 상위5일 제외 −3.42%.",
            day_horizon="6h·12h 지평은 3시장 전부 비용 후 마이너스 — 데이 트레이딩 기각, 24~72h 스윙에서만 플러스."))
    json.dump(out, open(f"{BASE}../evaluation_summaries/p119_intraday_swing_long_discovery_20261129.json", "w"),
              ensure_ascii=False, indent=1)
    print("written; activity:", json.dumps({k: {cid: v["oos"] for cid, v in d.items()} for k, d in out["activity"].items()}, ensure_ascii=False)[:1500])


if __name__ == "__main__":
    main()
