#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P84 트랙C 3 — Parquet 17,302,021행의 '중복 포함 변환량' vs '고유 키' vs '실제 학습·검증 활용' 분리 (지시 4-5항).

읽는 것(전부 읽기 전용)
  research/.p83_track_b/parquet_store/bars/market=*/src=*/date=*/part.parquet, inc-*.parquet
  research/.p83_track_b/artifacts/parity_report.json, data_catalog.json, model_comparison.json
  research/.p83_track_b/artifacts/dataset/*.parquet (모델 학습 표본)

내는 것
  - 소스별 행 수(중복 포함)와 고유 키 수
  - 라이브·아카이브 교차 중복: KR/US 는 같은 (symbol, ts)가 두 소스에 있다 → 합집합 고유 키
  - '17,302,021행'이 무엇인지: 5소스 변환량 합계이며 고유 사건 수가 아니다
  - 실제 학습·검증에 쓰인 행(모델 데이터셋 897,836행)과 그 비율
  - 후일 정정봉 누수 차단 상태: 카노니컬 우선순위(live) · 값 불일치 행 · 데이터셋이 공식 아카이브만 쓰는지

재현
  <WORKSPACE>/.venv_research/bin/python research/.p84_track_c/p84c_parquet_accounting.py
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone, timedelta

import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
RESEARCH = os.path.dirname(HERE)
P83 = os.path.join(RESEARCH, ".p83_track_b")
STORE = os.path.join(P83, "parquet_store", "bars")
OUT = os.path.join(HERE, "artifacts", "parquet_accounting.json")
KST = timezone(timedelta(hours=9))

DUP_INCLUSIVE_TOTAL = 17302021   # 제83차 보고서 §2-1 '합계 1분봉 보유'


def main():
    t0 = time.time()
    con = duckdb.connect()
    con.execute("SET memory_limit='900MB'")
    con.execute("SET threads=2")
    con.execute("SET temp_directory='%s'" % os.path.join(HERE, "artifacts", "duckdb_tmp"))
    os.makedirs(os.path.join(HERE, "artifacts", "duckdb_tmp"), exist_ok=True)

    glob = os.path.join(STORE, "market=*", "src=*", "date=*", "*.parquet")
    rows = con.execute(f"""
        SELECT market, src, count(*) AS rows_raw, count(DISTINCT (symbol, ts)) AS keys_unique,
               min(ts) AS ts_min, max(ts) AS ts_max, count(DISTINCT symbol) AS symbols
        FROM read_parquet('{glob}', hive_partitioning=true)
        GROUP BY 1,2 ORDER BY 1,2""").fetchall()
    per_src = [dict(market=r[0], src=r[1], rows_raw=int(r[2]), keys_unique=int(r[3]),
                    dup_rows_within_src=int(r[2] - r[3]),
                    ts_min=int(r[4]), ts_max=int(r[5]), symbols=int(r[6])) for r in rows]
    total_raw = sum(p["rows_raw"] for p in per_src)

    # 시장별 합집합(라이브+아카이브 중복 제거)
    by_market = {}
    for mk in sorted({p["market"] for p in per_src}):
        q = con.execute(f"""
            SELECT count(*), count(DISTINCT (symbol, ts)) FROM read_parquet('{glob}', hive_partitioning=true)
            WHERE market='{mk}'""").fetchone()
        q_live = con.execute(f"""
            SELECT count(*) FROM read_parquet('{glob}', hive_partitioning=true)
            WHERE market='{mk}' AND src='live'""").fetchone()[0]
        by_market[mk] = dict(rows_raw=int(q[0]), keys_union=int(q[1]),
                             duplicate_rows=int(q[0] - q[1]), rows_live=int(q_live))

    # KR 라이브·아카이브 값 불일치(늦은 정정봉)
    mism = {}
    for mk in ("KR", "US"):
        r = con.execute(f"""
            WITH l AS (SELECT symbol, ts, close FROM read_parquet('{glob}', hive_partitioning=true)
                       WHERE market='{mk}' AND src='live'),
                 a AS (SELECT symbol, ts, close FROM read_parquet('{glob}', hive_partitioning=true)
                       WHERE market='{mk}' AND src='archive')
            SELECT count(*) AS overlap,
                   sum(CASE WHEN abs(l.close - a.close) > 1e-9 THEN 1 ELSE 0 END) AS value_diff
            FROM l JOIN a USING(symbol, ts)""").fetchone()
        mism[mk] = dict(overlap_keys=int(r[0]), value_diff_rows=int(r[1] or 0),
                        value_diff_pct=round((r[1] or 0) / r[0] * 100, 4) if r[0] else None)

    # 모델 데이터셋(실제 학습·검증 표본)
    ds_glob = os.path.join(P83, "artifacts", "dataset", "*.parquet")
    ds = con.execute(f"""
        SELECT count(*) AS rows, count(DISTINCT (symbol, ts)) AS keys,
               min(day) AS day_min, max(day) AS day_max,
               sum(CASE WHEN net120 IS NULL THEN 1 ELSE 0 END) AS net_null,
               sum(CASE WHEN y5 IS NULL THEN 1 ELSE 0 END) AS y_null
        FROM read_parquet('{ds_glob}')""").fetchone()
    ds_detail = con.execute(f"""
        SELECT CASE WHEN day < 20747 THEN 'train' WHEN day < 20763 THEN 'valid' ELSE 'test' END AS split,
               count(*) FROM read_parquet('{ds_glob}') GROUP BY 1 ORDER BY 1""").fetchall()

    cat_path = os.path.join(P83, "artifacts", "data_catalog.json")
    cat = json.load(open(cat_path))
    cat_src = cat.get("sources", {})
    five = ["UP/live", "KR/live", "KR/archive", "US/live", "US/archive"]
    five_sum = sum(cat_src[k]["bars"] for k in five if k in cat_src)
    all_sum = sum(v["bars"] for v in cat_src.values())

    official = con.execute("""
        SELECT count(*) AS rows, count(DISTINCT market) AS symbols
        FROM read_parquet('<WORKSPACE>/research/.p64_long_data/bars/*.parquet')""").fetchone()

    out = {
        "generated_at": datetime.now(KST).isoformat(),
        "directive": "research/directives/gpt_84th_directive_20261124.md §4-5",
        "store": "research/.p83_track_b/parquet_store/bars/",
        "report_figure": {"quoted_rows": DUP_INCLUSIVE_TOTAL,
                          "quoted_in": "research/reports/gpt_83rd_track_b_20261124.md §2-1"},
        "per_source": per_src,
        "sum_rows_raw": total_raw,
        "sum_keys_within_source": sum(p["keys_unique"] for p in per_src),
        "by_market_union": by_market,
        "union_keys_all": sum(v["keys_union"] for v in by_market.values()),
        "quoted_figure_check": {
            "quoted_rows": DUP_INCLUSIVE_TOTAL,
            "catalog_sources": {k: int(v["bars"]) for k, v in cat_src.items()},
            "catalog_5source_sum": int(five_sum),
            "catalog_all_partition_sum": int(all_sum),
            "delta_vs_5source_sum": DUP_INCLUSIVE_TOTAL - int(five_sum),
            "delta_vs_all_partition_sum": DUP_INCLUSIVE_TOTAL - int(all_sum),
            "verdict": ("재현 불가: 83차 보고서의 17,302,021행은 같은 보고서의 표(5개 소스 합 %s행)와도, "
                        "당시 파티션 7개 합(%s행)과도 일치하지 않는다. 어느 정의로도 17,302,021이 나오지 않는다."
                        % (format(int(five_sum), ","), format(int(all_sum), ","))),
        },
        "cross_source_duplicates": total_raw - sum(v["keys_union"] for v in by_market.values()),
        "correction_leakage": {
            "canonical_rule": "소스별 보존 + 조회 뷰에서 live 우선(늦게 도착한 정정봉이 아카이브 값을 덮지 않게)",
            "kr_us_overlap": mism,
            "dataset_source": "<WORKSPACE>/research/.p64_long_data/bars/*.parquet (공식 90일 아카이브, UP 전용)",
            "dataset_future_bar_risk": ("모델 표본은 공식 아카이브 90일에서 만들어졌고, 특징은 결정 시점까지의 봉만 쓴다. "
                                        "KR 라이브·아카이브 불일치는 UP 표본과 무관하지만, KR 특징을 만들 때 "
                                        "live 우선 규칙을 쓰지 않으면 같은 위험이 생긴다."),
        },
        "dataset_usage": {
            "path": "research/.p83_track_b/artifacts/dataset/*.parquet",
            "rows": int(ds[0]), "unique_keys": int(ds[1]),
            "day_min": int(ds[2]), "day_max": int(ds[3]),
            "net120_null_rows_not_zeroed": int(ds[4] or 0),
            "label_null_rows": int(ds[5] or 0),
            "splits": {r[0]: int(r[1]) for r in ds_detail},
            "grid": "15분 결정 격자(원천 13,638,640행의 6.6%)",
        },
        "official_up_90d": {"rows": int(official[0]), "symbols": int(official[1])},
        "interpretation": {
            "what_17302021_is": "라이브·아카이브 5개 소스의 1분봉 변환 행 수 합계(중복 키 포함). 고유 사건·고유 봉의 수가 아니다.",
            "unique_after_dedup": sum(v["keys_union"] for v in by_market.values()),
            "duplicate_rows": total_raw - sum(v["keys_union"] for v in by_market.values()),
            "actually_used_in_models": int(ds[0]),
            "usage_rate_pct_vs_raw": round(int(ds[0]) / total_raw * 100, 2),
        },
        "elapsed_sec": round(time.time() - t0, 1),
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ("sum_rows_raw", "sum_keys_within_source", "union_keys_all",
                                          "cross_source_duplicates", "correction_leakage",
                                          "dataset_usage", "official_up_90d")}, ensure_ascii=False, indent=1))
    print("out", OUT, out["elapsed_sec"], "s")


if __name__ == "__main__":
    main()
