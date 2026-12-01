#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P105 — 04시 보고 블록: UP 5분 전종목 커버(병렬 수집) 비교 지표.

지시 #22061 3항의 보고 연결부. 값은 전부 실측에서 나온다:
  · 적용 전/후 회차별 고유 종목·재방문·수신 지연 — `bar_receipts` 한 번 범위 스캔(읽기 전용)
    (`research/p105_coverage_metrics.py`)
  · 적용 후 회차 실측(무거래 0건 / 수집 실패 / 429 구분) — `state/collect_metrics.jsonl`
  · 격리 A/B 시험(누락·중복·429·소요) — `research/evaluation_summaries/p105_ab_test_20261128.json`
  · 적용 시각·설정·롤백 경로 — `state/p105_apply.json`

호출부가 try/except 로 감싸므로, 파일이 없거나 형식이 달라도 보고 작성을 깨지 않는다.
"""
from __future__ import annotations

import json
from pathlib import Path

WS = Path("<WORKSPACE>")


def _f(x, nd=0, sign=False):
    if x is None:
        return "-"
    try:
        v = float(x)
    except (TypeError, ValueError):
        return "-"
    fmt = "%." + str(nd) + "f"
    s = fmt % v
    if sign and v > 0:
        s = "+" + s
    return s


def _m(v):
    """초 → 분 표기(소수 1자리)."""
    if v is None:
        return "-"
    try:
        return "%.1f분" % (float(v) / 60.0)
    except (TypeError, ValueError):
        return "-"


def p105_up_coverage_block(ctx=None) -> dict:
    import sys
    sys.path.insert(0, str(WS / "research"))
    import p105_coverage_metrics as CM

    ctx = ctx or {}
    lo_ep = ctx.get("lo_ep")
    hi_ep = ctx.get("hi_ep")
    if not lo_ep or not hi_ep:
        from datetime import datetime, timedelta
        cut = ctx.get("cutoff_dt")
        hi_ep = cut.timestamp() if cut else None
        lo_ep = hi_ep - 86400 if hi_ep else None
    if not lo_ep or not hi_ep:
        return {"lines": ["- `p105_coverage_105`: 창 시각 없음 — **미확인**"], "data": {}}

    d = CM.build(lo_ep, hi_ep)
    pre = (d.get("receipts") or {}).get("pre") or {}
    post = (d.get("receipts") or {}).get("post") or {}
    runs = d.get("runs") or {}
    ab = d.get("ab") or {}
    ap = d.get("apply") or {}
    sl = d.get("surge_lead") or {}
    cur = d.get("cursor") or {}

    L = []
    A = L.append
    A("### 8-9. UP 5분 전종목 커버 — 병렬 수집 (P105 / #22061)")
    A("")
    if not ap:
        A("- 적용 기록(`state/p105_apply.json`)이 없다 — 이번 회차 **미확인**(병렬 수집 미적용 상태일 수 있다).")
        A("")
        return {"lines": L, "data": {"error": "apply_missing"}}

    cfg = ap.get("config") or {}
    A("- **적용**: %s KST · %s단계 · 워커 %s · 캔들 %srps(같은 IP 공용 파일 토큰 버킷) · "
      "실시간 %s초→연장 %s초 · 롤백 `%s`" % (
          ap.get("applied_at", "-"), ap.get("stage", "-"), cfg.get("workers", "-"),
          cfg.get("rps", "-"), cfg.get("budget_s", "-"), cfg.get("max_s", "-"),
          (ap.get("rollback") or "-").split("/")[-1]))
    A("- **구조**: ① 추적 후보·거래대금 상위 24 → ② 신규 봉 가능 종목 → ③ 나머지 LRU 순으로 "
      "3워커 병렬 조회, DB 쓰기는 **단일 writer**(`bar_receipts.received_at`은 응답 수신 즉시 값, "
      "`INSERT OR IGNORE`로 최초 수신 시각 보존). 종목별 `COUNT/MIN/MAX` 집계를 회차 경로에서 제거"
      "(이 DB에서 건당 1~8초였다).")
    A("")
    A("| 항목 | 적용 전 | 적용 후 | 근거 |")
    A("|---|---:|---:|---|")
    A("| 5분 회차 수 | %s | %s | bar_receipts 5분 버킷 |" % (pre.get("buckets", 0), post.get("buckets", 0)))
    A("| 회차 고유 종목 p50 / p90 | %s / %s | %s / %s | 같은 버킷에 영수증이 생긴 종목 |" % (
        _f(pre.get("unique_per_bucket_p50")), _f(pre.get("unique_per_bucket_p90")),
        _f(post.get("unique_per_bucket_p50")), _f(post.get("unique_per_bucket_p90"))))
    A("| 회차 **조회** 종목(모듈 실측) | 101~119(커서) | %s 평균(최대 %s) | collect_metrics |" % (
        _f(runs.get("attempted_avg"), 1), _f(runs.get("attempted_max"))))
    A("| 유효 봉(신규 행) 수신 종목 | - | %s/회차 | collect_metrics `new_bar_markets` |" % (
        _f(runs.get("new_bar_markets_avg"), 1),))
    A("| 무거래(정상, 새 봉 0건) | - | %s/회차 | `no_new_row`(응답은 정상·새 행 0) |" % (
        _f(runs.get("no_new_row_avg"), 1),))
    A("| 응답에 봉 자체가 없던 종목 | - | %s/회차 | `ok_no_bar`(신규·거래중단) |" % (
        _f(runs.get("ok_no_bar_avg"), 1),))
    A("| 수집 실패(HTTP·타임아웃) | - | %s/회차(누적 %s, 429 %s) | `errors`·`http_429` |" % (
        _f(runs.get("errors_avg"), 2), _f(runs.get("errors_total")), _f(runs.get("http_429_total"))))
    A("| 비우선 종목 재방문 p50 / p90 / 최대 | %s / %s / %s | %s / %s / %s | bar_receipts 연속 간격 |" % (
        _m(pre.get("nonprio_revisit_p50_s")), _m(pre.get("nonprio_revisit_p90_s")),
        _m(pre.get("nonprio_revisit_max_s")), _m(post.get("nonprio_revisit_p50_s")),
        _m(post.get("nonprio_revisit_p90_s")), _m(post.get("nonprio_revisit_max_s"))))
    A("| 봉 수신 지연 p50 / p90 (발송 가능 시점) | %s초 / %s초 | %s초 / %s초 | received_at − 봉 마감 |" % (
        _f(pre.get("lag_p50_s")), _f(pre.get("lag_p90_s")),
        _f(post.get("lag_p50_s")), _f(post.get("lag_p90_s"))))
    A("| 90초 초과 지연 비율 | %s%% | %s%% | 같은 원천 |" % (
        _f(pre.get("lag_over_90s_pct"), 1), _f(post.get("lag_over_90s_pct"), 1)))
    A("| 봉 마감 60초 내 확보(=대응 가능) | %s%% | %s%% | 같은 원천 |" % (
        _f(pre.get("lag_le_60s_pct"), 1), _f(post.get("lag_le_60s_pct"), 1)))
    A("")
    A("- **발송 지연**: 위 '봉 수신 지연'이 알림이 판정 가능해지는 시점이다. 적용 후 회차 실측 "
      "p50 %s초/p90 %s초(최대 수집 %s초, 총 회차 %s초)로 60초 상한 대비 여유 %s초." % (
          _f(runs.get("lag_p50_avg")), _f(runs.get("lag_p90_avg")),
          _f(runs.get("collect_end_max"), 1), _f(runs.get("elapsed_max"), 1),
          _f(60 - (runs.get("elapsed_max") or 0), 1)))
    A("- **급등 선행 포착**: 5분 스냅샷 +5%% 사건 중 **사건 2분 전 안에 그 종목의 최신 봉이 "
      "도착해 있던** 사건 — 적용 전 %s/%s건(%s%%) → 적용 후 %s/%s건(%s%%) · 직전 봉 나이 p50 %s초 → %s초." % (
          sl.get("pre", {}).get("fresh", 0), sl.get("pre", {}).get("n", 0),
          _f(sl.get("pre", {}).get("fresh_pct"), 1),
          sl.get("post", {}).get("fresh", 0), sl.get("post", {}).get("n", 0),
          _f(sl.get("post", {}).get("fresh_pct"), 1),
          _f(sl.get("pre", {}).get("age_p50_s")), _f(sl.get("post", {}).get("age_p50_s"))))
    if not sl.get("post", {}).get("n"):
        A("  - 적용 후 표본이 아직 0건이다(적용 직후 창) — 다음 04시 보고에서 채워진다.")
    A("- **격리 A/B 시험**(%s, 3회차·같은 입력·사본 DB): 누락 %s/%s봉(%s%%) vs 기존 %s/%s봉(%s%%) · "
      "방문 종목 기준 누락 %s/%s vs %s/%s · 429 %s vs %s · 회차 조회 %s vs %s종목." % (
          ab.get("at", "-"),
          _f(ab.get("sweep_B", {}).get("missing_bars")), _f(ab.get("sweep", {}).get("truth_bars_in_window")),
          _f(100.0 * (ab.get("sweep_B", {}).get("missing_bars") or 0)
             / max(1, ab.get("sweep", {}).get("truth_bars_in_window") or 1), 2),
          _f(ab.get("sweep_A", {}).get("missing_bars")), _f(ab.get("sweep", {}).get("truth_bars_in_window")),
          _f(100.0 * (ab.get("sweep_A", {}).get("missing_bars") or 0)
             / max(1, ab.get("sweep", {}).get("truth_bars_in_window") or 1), 2),
          _f(ab.get("loss_B", {}).get("missing_bars")), _f(ab.get("loss_B", {}).get("bars_checkable")),
          _f(ab.get("loss_A", {}).get("missing_bars")), _f(ab.get("loss_A", {}).get("bars_checkable")),
          _f(ab.get("arm_B", {}).get("http_429")), _f(ab.get("arm_A", {}).get("http_429")),
          _f(ab.get("arm_B", {}).get("unique_avg"), 0), _f(ab.get("arm_A", {}).get("unique_avg"), 0)))
    A("- **한계**: 업비트 캔들 한도는 실측 **8회/초**(9rps 108요청 중 28건 429 · 8.0/7.5rps 는 0). 302종목 전수는 "
      "38초가 필요해 micro(호가+체결 15초)·60초 상한과 함께 지킬 수 없다. 그래서 **신규 봉이 필요한 "
      "종목은 매 회차 전수**, 조용한 종목은 LRU 로 채운다(회차 미방문 %s종목). 2단계(8.0rps·36초)는 "
      "1단계 실측을 본 뒤 별도로 올린다(현재 미적용)." % _f(runs.get("not_visited_avg"), 1))
    A("")
    return {
        "lines": L,
        "data": {
            "apply": ap, "pre": pre, "post": post, "runs": runs,
            "surge_lead": sl, "ab": ab,
            "cursor": {k: cur.get(k) for k in (
                "collect_mode", "collect_workers", "collect_rps", "collect_end_s",
                "last_unique_fetched", "collect_not_visited", "last_http_429_count")},
        },
    }
