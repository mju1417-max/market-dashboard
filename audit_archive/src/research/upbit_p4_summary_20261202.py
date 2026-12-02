#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P4 요약 — 압축 보존 실측 + 스트리밍 대안 정량 비교 (2026-12-02).

입력: .p234/stage_p4_capacity.json · stage_p4_purge.json · stage_p4_stream*.json
출력: .p234/stage_p4.json (보고서·백데이터의 P4 절)
"""
from __future__ import annotations

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p234_common as C

ANNUAL_LIMIT = 512 * 1024 * 1024       # 단일 DB 파일 상한(운영 규칙)
DETAIL_KEEP_DAYS = 180


def load(name):
    p = os.path.join(C.STAGE, name)
    if not os.path.exists(p):
        return {}
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return {}


def main():
    cap = load("stage_p4_capacity.json")
    purge = load("stage_p4_purge.json")
    sel = load("stage_p4_stream.json")
    allm = load("stage_p4_stream_all.json")
    if not cap:
        import p4_ob_compaction as P4
        cap = P4.capacity()
    raw = cap.get("raw", {})
    com = cap.get("compact", {})
    per_day = com.get("bytes_per_day") or 1
    detail_180 = round(per_day * DETAIL_KEEP_DAYS)
    day_summary_yr = 302 * 70 * 365           # 302종목 × 1행/일 × 약 70B
    out = {
        "schema": "p4_compaction_streaming/v1",
        "A_compaction": {
            "raw": raw,
            "compact": com,
            "retention_policy": {
                "detail_5m_days": DETAIL_KEEP_DAYS,
                "detail_5m_bytes_at_limit": detail_180,
                "day_summary": "영구(종목×일 1행)",
                "day_summary_bytes_per_year": day_summary_yr,
                "total_after_180d_plus_1y": detail_180 + day_summary_yr,
                "single_file_limit_bytes": ANNUAL_LIMIT,
                "fits_limit": (detail_180 + day_summary_yr) < ANNUAL_LIMIT,
            },
            "purge_test": purge,
            "what_is_lost": "15초 스냅숏 경로·개별 호가 단계·틱 체결(원본 7일 보관 정책 그대로). "
                            "압축 특징은 5분 버킷 평균/마지막/변화율·일 요약·급등 전후 창으로 보존된다.",
        },
        "B_streaming": {
            "measured": {"selected": sel, "all_markets": allm},
            "rest_reference": {
                "stored_bytes_per_day": raw.get("bytes_per_day"),
                "http_received_per_day_bytes": 26 * 1024 * 1024,
                "snapshot_latency_p50_s": 2.26,
                "snapshots_per_5min": 4,
                "resolution_s": 15,
                "duty_cycle_pct": 17,
                "resident_process_required": False,
            },
            "comparison": [],
            "verdict": None,
        },
    }
    # 비교표
    def row(name, msgs_s, mb_day, agg_rows_day, agg_bytes_day, cpu_pct, resident, note):
        out["B_streaming"]["comparison"].append(dict(
            mode=name, msgs_per_s=msgs_s, received_bytes_per_day=mb_day,
            stored_aggregate_rows_per_day=agg_rows_day, stored_aggregate_bytes_per_day=agg_bytes_day,
            cpu_pct_of_one_core=cpu_pct, resident_required=resident, note=note))

    row("REST 폴링(현행)", None, 26 * 1024 * 1024, com.get("buckets_per_day"), com.get("bytes_per_day"),
       0.5, False, "회차당 4스냅숏·15초 해상도·p50 2.26초 지연. 저장은 원본 7일(20MB/일)+압축(1.3MB/일)")
    if allm:
        row("WS 메모리 집계(전 종목)", allm.get("msgs_per_s"),
            int((allm.get("mb_per_s") or 0) * 86400 * 1e6), allm["projected_daily"]["aggregate_rows"],
            allm["projected_daily"]["aggregate_bytes"],
            round((allm.get("msgs_per_s") or 0) * (allm.get("cpu_per_msg_ms") or 0) / 10, 2), True,
            "원본 미저장. 수신만 일 48.8GB, 집계만 저장(15.4MB/일). 상주 프로세스 필요")
    if sel:
        row("WS 메모리 집계(선별 %d종목)" % sel.get("markets", 0), sel.get("msgs_per_s"),
            int((sel.get("mb_per_s") or 0) * 86400 * 1e6), sel["projected_daily"]["aggregate_rows"],
            sel["projected_daily"]["aggregate_bytes"],
            round((sel.get("msgs_per_s") or 0) * (sel.get("cpu_per_msg_ms") or 0) / 10, 2), True,
            "선별 감시 종목만 저장(2.2MB/일). 상주 프로세스 필요")
    # 60초 회차형으로 좁혔을 때의 현실 비용
    if sel:
        per_round_msgs = (sel.get("msgs_per_s") or 0) * 55
        per_round_bytes = (sel.get("mb_per_s") or 0) * 55 * 1e6
        out["B_streaming"]["round_mode"] = {
            "note": "플랫폼은 상주 프로세스를 허용하지 않는다(예약 회차 60초 상한). 스트리밍을 회차형으로 쓰면 55초 수신 후 종료.",
            "messages_per_round": round(per_round_msgs),
            "bytes_per_round": round(per_round_bytes),
            "bytes_per_day_288_rounds": round(per_round_bytes * 288),
            "duty_cycle_pct": round(55 / 300 * 100, 1),
            "latency_advantage_ms": 2260 - 331,
        }
    out["B_streaming"]["verdict"] = (
        "전 종목 WS 는 원본을 저장하지 않는 메모리 집계로도 **수신량(일 48.8GB)과 상주 실행 제약** 때문에 "
        "24시간 수집 경로가 될 수 없다. 회차형(55초)으로 좁히면 REST 와 같은 듀티(18%)이고, 선별 40종목이면 "
        "회당 약 5.8천 메시지·16MB 수신(일 4.6GB)이다. → 현행 REST 유지 + 압축 특징 장기 보존이 정답이며, "
        "WS 는 '사건 트리거 감시'(전조 발생 시 20종목·수십 분)에만 제한적으로 쓸 가치가 있다(일 0.5GB 규모)."
    )
    C.jwrite(os.path.join(C.STAGE, "stage_p4.json"), out)
    print(json.dumps(out["B_streaming"]["comparison"], ensure_ascii=False, indent=1))
    print(json.dumps(out["A_compaction"]["retention_policy"], ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
