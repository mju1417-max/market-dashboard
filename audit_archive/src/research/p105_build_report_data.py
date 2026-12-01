#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P105 — 보고서·백데이터 생성기(2026-11-28).

산출
  · `research/evaluation_summaries/p105_up_parallel_5m_coverage_20261128.json`
      적용 전/후 실측 비교 + 격리 A/B 결과 + 적용 설정·롤백 + 판단/한계.
  · `research/reports/p105_up_parallel_5m_coverage_20261128.md` 본문에 넣을 표 문자열은
    이 스크립트가 만들지 않는다(보고서는 사람이 읽는 문서, 값은 JSON과 04시 블록이 원천).

실행: python3 research/p105_build_report_data.py [--hours 24] [--out PATH]
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import p105_coverage_metrics as CM  # noqa: E402

KST = timezone(timedelta(hours=9))


def post_events(split_ep, hi_ep, limit=15):
    """적용 후 급등 사건 중 '직전 봉이 사건 2분 전 안에 도착했던' 사건 목록(최대 limit건)."""
    import sqlite3
    p = CM.UP_DB
    surges = (CM._jload(CM.UP_STATE / "surge_patterns.json", {}) or {}).get("surges") or []
    conn = sqlite3.connect("file:%s?mode=ro" % p, uri=True)
    conn.execute("PRAGMA query_only=ON")
    out = []
    try:
        for s in surges:
            try:
                t = datetime.fromisoformat(str(s.get("detected_at"))).timestamp()
            except Exception:
                continue
            if t < split_ep or t >= hi_ep or t < split_ep:
                continue
            row = conn.execute(
                "SELECT MAX(received_at) FROM bar_receipts WHERE market = ? AND received_at <= ?",
                (s.get("market"), int(t))).fetchone()
            age = (int(t) - int(row[0])) if row and row[0] else None
            out.append({
                "market": s.get("market"), "name": s.get("name"),
                "detected_kst": datetime.fromtimestamp(t, KST).strftime("%m-%d %H:%M:%S"),
                "jump_pct": s.get("jump_pct_since_prev"),
                "prev_bar_age_s": age,
                "fresh_le_120s": (age is not None and age <= 120),
            })
    finally:
        conn.close()
    out.sort(key=lambda r: r["detected_kst"])
    return out[-limit:]


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=float, default=24.0)
    ap.add_argument("--out", default=str(WS / "research" / "evaluation_summaries"
                                         / "p105_up_parallel_5m_coverage_20261128.json"))
    a = ap.parse_args(argv)
    t0 = time.time()
    apply_ = CM.load_apply()
    split = int(apply_.get("applied_epoch") or 0)
    hi = int(time.time())
    lo = (split - a.hours * 3600) if split else hi - a.hours * 3600
    d = CM.build(lo, hi)
    ab = CM.ab_test()
    ab_path = WS / "research" / "evaluation_summaries" / "p105_ab_test_20261128.json"
    ab_raw = CM._jload(ab_path, {}) or {}
    payload = {
        "schema": "p105_up_parallel_5m_coverage/1",
        "at": datetime.now(KST).isoformat(timespec="seconds"),
        "issue": "#22061",
        "scope": {
            "action": "scheduled-actions/📈-업비트-모의투자-분석",
            "module": "scheduled-actions/📈-업비트-모의투자-분석/up_parallel_collect.py",
            "harness": "research/p105_ab_test.py",
            "metrics": "research/p105_coverage_metrics.py",
            "report_block": "research/p105_up_coverage_block.py",
            "rollback": apply_.get("rollback"),
        },
        "apply": apply_,
        "window": {"lo_kst": datetime.fromtimestamp(lo, KST).strftime("%Y-%m-%d %H:%M"),
                   "hi_kst": datetime.fromtimestamp(hi, KST).strftime("%Y-%m-%d %H:%M"),
                   "split_kst": datetime.fromtimestamp(split, KST).strftime("%Y-%m-%d %H:%M")
                   if split else None},
        "compare": d["receipts"],
        "runs": d["runs"],
        "surge_lead": d["surge_lead"],
        "post_events": post_events(split, hi) if split else [],
        "ab_test": ab,
        "ab_test_raw_meta": {k: ab_raw.get(k) for k in ("at", "policy", "duplicates_A", "duplicates_B",
                                                        "loss_check_after_last_visit")},
        "findings": {
            "kst_utc_bug": "격리 시험이 잡은 결함: fetch_log.latest_kst(KST)를 UTC로 파싱해 마지막 봉이 9시간 미래가 되고, "
                           "신규 봉 판정이 전부 '아니오'·증분 count가 5로 고정됐다. 수정 후 누락 0/361.",
            "inprogress_cut": "회차가 분 경계를 넘으면 job 생성 시각 기준 필터가 방금 닫힌 봉을 '진행 중'으로 버렸다"
                              "(08:48 봉 유실). 요청 시점 분 기준으로 수정.",
            "per_market_count": "종목별 COUNT/MIN/MAX 집계가 이 NFS DB에서 건당 1~8초 — 회차 경로에서 제거하고 "
                                "회차 시작 1회 스냅샷 + 회차 끝 1회 flush 로 바꿨다.",
            "rate_limit": "캔들 한도는 실측 8회/초(9rps → 108건 중 28건 429, 8.0/7.5 → 0). 공용 파일 버킷으로 "
                          "같은 IP의 다른 프로세스와 한도를 공유한다.",
        },
        "limits": [
            "302종목 전수 조회는 8회/초에서 38초 — micro(호가+체결 15~16초)와 60초 상한을 함께 지킬 수 없다.",
            "1단계는 '신규 봉이 필요한 종목 전수 + LRU 잔여' 방식: 회차 232~242마켓(302 중), 미방문 60~68마켓은 다음 회차 LRU 로 돈다.",
            "2단계(연장 36초·회차 288마켓)는 micro 를 호가만으로 낮추는 맞교환 — 별도 판단 필요.",
            "수신 지연 지표는 회차 단위라 초 단위 정밀도가 아니라 '몇 분 안에 들어왔나'로 읽어야 한다.",
        ],
        "elapsed_s": round(time.time() - t0, 1),
    }
    outp = Path(a.out)
    outp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"out": str(outp), "runs": d["runs"].get("runs"),
                      "pre_buckets": d["receipts"]["pre"]["buckets"],
                      "post_buckets": d["receipts"]["post"]["buckets"],
                      "elapsed_s": payload["elapsed_s"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
