#!/usr/bin/env python3
"""P77 트랙B — 백데이터 JSON 번들 생성."""
import json, os, glob
from datetime import datetime, timezone, timedelta

BASE = "<WORKSPACE>/research/.p77_track_b"
OUT = f"{BASE}/out"
DST = "<WORKSPACE>/research/evaluation_summaries/gpt_77th_track_b_20261123.json"
KST = timezone(timedelta(hours=9))
TAGS = ["UP_full", "KR_full", "US_regular", "US_extended"]


def L(p, default=None):
    return json.load(open(p)) if os.path.exists(p) else default


bundle = dict(
    round="GPT 제74·75·76차 후속 — 77차 트랙B (신규 상승선행 패턴·전략경쟁·US 프리마켓 비교)",
    generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
    boundary=dict(read_only=True, prod_files_changed=0, reservations_changed=0, live_orders=0,
                  workdir="research/.p77_track_b", db_access="mode=ro + PRAGMA query_only=ON"),
    cost_model={
        "UP": dict(roundtrip_pct=0.20, note="수수료 0.05%×2 + 슬리피지 0.10%"),
        "KR": dict(roundtrip_pct=0.41, note="수수료 0.03% + 거래세 0.23% + 슬리피지 0.15%"),
        "US": dict(roundtrip_pct=0.20, note="수수료 0.02% + 슬리피지 0.18%")},
    eligibility=dict(
        UP="60분 거래대금 ≥ 1억원, 가격 ≥ 10원, 특징 이력 240분",
        KR="60분 거래대금 ≥ 5천만원, 가격 ≥ 1,000원, 특징 이력 240분, 정규장 09:00-15:30",
        US="60분 거래대금 ≥ $100k, 가격 ≥ $1, 특징 이력 240분, 정규장 09:30-16:00(확장 모델은 04:00부터)"),
    data_findings={
        "premarket_zero_volume": dict(bars=313471, zero_volume=313471, share=1.0,
                                      regular_bars=4703832, regular_zero_volume=32602,
                                      meaning="미국 프리마켓 1분봉은 가격만 있고 volume=0 → 거래량·거래대금 기반 특징과 유동성 게이트 사용 불가"),
        "surge_definition": "+5% / 30분(고가 기준), 종목별 60분 쿨다운",
        "db_live": "1분봉 DB는 수집 중이라 스캔 간 표본이 수십 봉 단위로 변동"},
    markets={}, patterns={}, strategies={}, why={},
    us_session=L(f"{OUT}/us_session_compare.json"),
    us_premarket=L(f"{OUT}/us_premarket_price_only.json"),
    ledger_summary=None, verification=L("<WORKSPACE>/research/test_results/verify_p77_track_b_20261123.json"),
    code_changelog=[
        dict(file="research/.p77_track_b/p77b_common.py", version="p77b-v1.0",
             funcs=["load_symbol", "session_mask", "block_features", "forward_labels", "exit_rules", "pattern_masks"],
             desc="1분봉 읽기전용 로더 + 시점고정 특징/라벨/청산규칙 + 패턴 5종 정의",
             execution_log="out/logs/scan_*.log"),
        dict(file="research/.p77_track_b/p77b_scan.py", version="p77b-v1.0",
             funcs=["main", "build_market_index"],
             desc="3시장 전수 스캔: 기저확률·패턴신호·기준선신호·급등사건·특징구간 리프트",
             execution_log="out/logs/scan_UP.log, scan_KR.log, scan_USR.log, scan_USE.log"),
        dict(file="research/.p77_track_b/p77b_analyze.py", version="p77b-v1.0",
             funcs=["main", "wilson", "boot_ci"],
             desc="패턴별 조건부확률·Wilson CI·리프트·선행시간·비용차감 기대수익·대조군 비교",
             execution_log="out/logs/an_UP.log 등"),
        dict(file="research/.p77_track_b/p77b_strategy.py", version="p77b-v1.0",
             funcs=["simulate", "fit_logit", "run"],
             desc="예측공식×실행규칙 분리 경쟁(3슬롯 포트폴리오, 로지스틱 결합)",
             execution_log="out/logs/st_UP.log 등"),
        dict(file="research/.p77_track_b/p77b_why.py", version="p77b-v1.0",
             funcs=["main"],
             desc="손익분기 승률 대비 실제 승률, +2% 도달 신호의 역행(MAE) 분석",
             execution_log="out/logs/why_UP.log 등"),
        dict(file="research/.p77_track_b/p77b_us_session.py", version="p77b-v1.0",
             funcs=["main", "session_of", "port"],
             desc="미국 정규장 모델 vs 확장시간 모델 비교",
             execution_log="out/logs/session.log"),
        dict(file="research/.p77_track_b/p77b_us_premarket.py", version="p77b-v1.0",
             funcs=["main"],
             desc="프리마켓 가격전용 모델(거래량 0 문제 반영)",
             execution_log="out/logs/premarket.log"),
    ])

for tag in TAGS:
    market = tag.split("_")[0]
    b = L(f"{OUT}/baseline_{tag}.json")
    a = L(f"{OUT}/analysis_{tag}.json")
    s = L(f"{OUT}/strategy_{tag}.json")
    w = L(f"{OUT}/why_{tag}.json")
    bundle["markets"][tag] = dict(
        symbols=b["symbols"], eligible_bars=b["eligible_bars"], blocks=b["blocks"],
        split_date=b["split_date"], days=b["days"], surges=b["surges"],
        surges_eligible=b["surges_eligible"], raw_occurrences=b.get("raw_occurrences"),
        baseline_tables=b["tables"])
    bundle["patterns"][tag] = a["patterns"]
    bundle["strategies"][tag] = dict(logistic=s["logistic"], benchmarks=s["benchmarks"],
                                     strategies={k: dict(verdict=v["verdict"], n_candidates=v["n_candidates"],
                                                         best_oos=v["best_oos"],
                                                         unconstrained=v.get("unconstrained"),
                                                         oos=v["oos"], train=v["train"])
                                                  for k, v in s["strategies"].items()})
    bundle["why"][tag] = w
    bundle.setdefault("capture", {})[tag] = {k: a.get(k) for k in ("capture_all", "capture_oos")}
    if a.get("discovery_top_bins"):
        bundle.setdefault("discovery_top_bins", {})[tag] = a["discovery_top_bins"][:15]
        bundle.setdefault("discovery_bottom_bins", {})[tag] = a["discovery_bottom_bins"][:10]

led = L(f"{BASE}/strategy_ledger.json")
if led:
    from collections import Counter
    bundle["ledger_summary"] = dict(
        path="research/.p77_track_b/strategy_ledger.json", experiments=len(led["experiments"]),
        verdicts=dict(Counter(e["verdict"] for e in led["experiments"])),
        by_stage=dict(Counter(k for e in led["experiments"] for k, v in e["stage"].items() if v["done"])))

json.dump(bundle, open(DST, "w"), ensure_ascii=False, indent=1)
print("written", DST, round(os.path.getsize(DST) / 1024, 1), "KB")
print(json.dumps(bundle["ledger_summary"], ensure_ascii=False))
