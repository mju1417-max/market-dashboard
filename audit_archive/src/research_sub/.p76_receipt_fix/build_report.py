#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""76차 P0 보고서 생성 — ab_compare_result.json + 원장 읽기전용 실측으로 MD/JSON 을 만든다."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import statistics
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
W = RES / ".p76_receipt_fix"
LEDGER = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
MK_DB = {
    "UP": WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "KR": WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "US": WS / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def ro(p):
    c = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=20)
    c.execute("pragma query_only=ON")
    return c


def buckets(lags):
    b = {"0-60": 0, "60-300": 0, "300-900": 0, "900-1800": 0, ">=1800": 0}
    for l in lags:
        if l < 60:
            b["0-60"] += 1
        elif l < 300:
            b["60-300"] += 1
        elif l < 900:
            b["300-900"] += 1
        elif l < 1800:
            b["900-1800"] += 1
        else:
            b[">=1800"] += 1
    return b


def market_schema():
    out = {}
    for m, p in MK_DB.items():
        c = ro(p)
        cols = [r[1] for r in c.execute("PRAGMA table_info(bar_receipts)")]
        n, nd, mn, mx = c.execute(
            "select count(*), count(distinct received_at), min(received_at), max(received_at) "
            "from bar_receipts").fetchone()
        # 최근 500봉의 수신 지연(봉 마감 이후 초) — '지금 수집이 얼마나 빠른가'
        lags = [r[0] - (r[1] + 60) for r in
                c.execute("select received_at, bar_ts from bar_receipts order by bar_ts desc limit 500")]
        c.close()
        out[m] = dict(db=str(p.relative_to(WS)), bar_receipts_cols=cols,
                      rows=n, distinct_received_at=nd, min_received_at=mn, max_received_at=mx,
                      recent500_lag_sec=dict(min=min(lags), p50=int(statistics.median(lags)), max=max(lags))
                      if lags else None)
    return out


def ledger_state():
    c = ro(LEDGER)
    try:
        per = {m: dict(rows=n, first_received=f, collector_received=cr,
                       late=late, catch_up=cu)
               for m, n, f, cr, late, cu in c.execute(
                   "select market, count(*), sum(first_received_ts is not null), "
                   "sum(collector_received_at is not null), sum(capture_class='late_observation'), "
                   "sum(capture_class='catch_up_window') from prod_signals group by market")}
        tot = c.execute("select count(*), sum(first_received_ts is not null), "
                        "sum(collector_received_at is not null) from prod_signals").fetchone()
        viol = c.execute("select count(*) from prod_signals where first_received_ts is not null "
                         "and decision_at is not null and first_received_ts > decision_at").fetchone()[0]
        shadows = [dict(prod_id=p, market=m, rule=r, status=s, stale_max_sec=sm, registered_at=ra)
                   for p, m, r, s, sm, ra in c.execute(
                       "select prod_id, market, rule_id, status, stale_max_sec, registered_at "
                       "from prod_shadow order by market")]
    finally:
        c.close()
    return dict(rows=tot[0], first_received=tot[1], collector_received=tot[2],
                first_received_after_decision=viol, per_market=per, shadows=shadows)


def main():
    ab = json.loads((W / "ab_compare_result.json").read_text(encoding="utf-8"))
    a, b, cc = ab["a_readonly"], ab["b_classify_saved"], ab["c_stage_runs"]
    led = ledger_state()
    out = dict(
        report="bar_receipts 영수증 매칭 최소수정 · 회귀검증 (76차 P0)",
        generated_at=__import__("datetime").datetime.now().astimezone().isoformat(),
        approval="#14141 조건부 즉시 수정 승인",
        scope=dict(changed_files=["research/production_connected.py"], unchanged=[
            "수집기 코드·수집 DB 3종 스키마/데이터(읽기전용 접근만)",
            "기존 모의매매 forward_tracker*.py", "동결 전략 P1/P2·GEN2/GEN3·ZVOL·KR_S16/VCP·US_GEN16/WAVE",
            "실거래·자동주문", "예약 파일 action.md / check.sh"]),
        hashes=dict(before=sha(W / "production_connected.py.before"),
                    after=sha(RES / "production_connected.py"),
                    applied_copy=sha(W / "production_connected.py.applied")),
        artifacts=dict(backup=str((W / "production_connected.py.before").relative_to(WS)),
                       patch=str((W / "bar_receipts_join.patch").relative_to(WS)),
                       rollback=str((W / "rollback_receipt_fix.sh").relative_to(WS)),
                       ab=str((W / "ab_compare_result.json").relative_to(WS))),
        schema=market_schema(),
        root_cause=dict(
            code="research/production_connected.py::_receipts() (구 L322)",
            query_before="select bar_ts, received_at from bar_receipts where symbol=? and bar_ts between ? and ?",
            fact="업비트 수집기 bar_receipts 의 종목 키 컬럼은 market (KR·US 는 symbol)",
            effect="UP 75/75 조회가 OperationalError(no such column: symbol) → except Exception: return {} 로 삼켜짐",
            consequence="UP 신호 전 행 first_received_ts NULL (수집 실패가 아니라 조회 결함)"),
        fix=dict(
            auto_detect="PRAGMA table_info(bar_receipts) 로 symbol/market 판별(DB 경로별 캐시)",
            failures_visible="스키마/조회 실패는 RECEIPT_DIAG.schema_errors·query_errors 에 사유 기록"
                             "(run·classify 출력에 receipts 로 첨부, 조용히 삼키지 않음)",
            causality_gate="receipt_usable(): 봉 마감 이전 수신=implausible, 판단(decision) 이후 수신=backfill_receipt"
                           " → first_received_ts 로 쓰지 않고 latency_source_json 에 raw 값과 사유를 남김",
            no_substitution="봉 시각·사후 계산 시각으로 대체하지 않음(원칙 유지)"),
        before_after=dict(
            readonly_same_rows=a["per_market"],
            readonly_errors_before=a["before"]["errors"],
            readonly_totals=dict(before_matched=a["before"]["matched"], after_matched=a["after"]["matched"]),
            classify_saved={tag: dict(by_market=v.get("by_market"), capture_classes=v.get("capture_classes"),
                                      lag_sec=v.get("lag_sec"), receipts=(v.get("result") or {}).get("receipts"))
                            for tag, v in b["persisted"].items()},
            classify_errors=b["errors"]),
        distribution={},
        ledger_now=led,
        verification=dict(
            py_compile=True,
            stage_runs={k: dict(rc=v.get("rc"), status=v.get("status"), detail=v.get("detail"),
                                receipts=v.get("receipts_diag"), stderr_tail=v.get("stderr_tail"))
                        for k, v in cc["runs"].items()},
            status_readonly_prod=cc["status_readonly"],
            sandbox_check=dict(command="scheduled-action check scheduled-actions/🔬-자가발전-패턴-연구",
                               outcome="quiet(exit 1, 정상)", prod_last=json.loads(
                                   (WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" /
                                    ".prod_last.json").read_text(encoding="utf-8")),
                               heartbeat_tail=[l for l in (WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" /
                                                           "state" / "check_heartbeat.log").read_text(
                                   encoding="utf-8").strip().splitlines()][-1:]),
        ),
    )
    # 수신 지연 분포(수정 후 격리 사본 실측)
    for tag in ("before", "after"):
        p = W / "ab" / ("ledger_%s.db" % tag)
        c = ro(p)
        d = {}
        for m in ("UP", "US"):
            lags = [r[0] - r[1] for r in c.execute(
                "select collector_received_at, bar_close_at from prod_signals "
                "where market=? and collector_received_at is not null and bar_close_at is not null", (m,))]
            d[m] = dict(n=len(lags), buckets=buckets(sorted(lags)),
                        min=min(lags) if lags else None, p50=int(statistics.median(lags)) if lags else None,
                        max=max(lags) if lags else None)
        d["first_received_after_decision"] = c.execute(
            "select count(*) from prod_signals where first_received_ts is not null and decision_at is not null "
            "and first_received_ts > decision_at").fetchone()[0]
        c.close()
        out["distribution"][tag] = d
    (W / "receipt_fix_report_20261123.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(dict(ledger_now=led, distribution=out["distribution"],
                          hashes=out["hashes"]), ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
