#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/collector_dedup_audit_20261120.py — 22차 P0-4 수집 중복 조회 제거 실측·시뮬.

무엇을 재는가
  회차(5분)마다 수집기(check.sh)는 ① 전진검증 장부 보유·대기 + 24h 거래대금 상위 72종목을
  먼저 받고 ② 나머지 전 종목을 `collector_cursor.next_idx` 부터 순환 수집한다.
  수정 전에는 ①에서 받은 종목을 ②가 **다시** 받아 회차당 44~50건이 중복 조회됐다.
  수정 후에는 ①에서 조회를 마친 마켓을 회차 조회 완료 집합(fetched_now)에 넣고 ②가 건너뛴다.

  이 스크립트는 **같은 요청 예산**에서 커서 시작 위치 302가지를 모두 돌려(전수)
  수정 전/후의 고유 마켓·중복·회차 누락을 계산한다. 실제 실행값은
  `state/collector_cursor.json` 의 last_unique_fetched·last_dedup_skipped·
  last_api_candle_requests 로 대조한다(이 값들은 22차 수정에서 새로 기록된다).

  우선 감시 목록은 check.sh 와 같은 규칙으로 재구성한다:
  전진검증 장부(pending/open) → 24h 거래대금 상위(`state/market_history.json` 의 prev_snapshot).
  실시간 ticker 와 스냅숏의 순위가 조금 다를 수 있으므로 [근사] 표시를 남긴다.

사용: python3 research/collector_dedup_audit_20261120.py
출력: research/collector_dedup_audit_20261120.json
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
UP = WS / "scheduled-actions" / "📈-업비트-모의투자-분석"
STATE = UP / "state"
GRADE = WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
OUT = WS / "research" / "collector_dedup_audit_20261120.json"
KST = timezone(timedelta(hours=9))


def load(p, default):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def priority_list(markets):
    """check.sh 와 같은 규칙으로 우선 감시 72종목 재구성."""
    ft = []
    for d in (STATE, GRADE):
        for name in ("forward_trades.json", "forward_trades_gen2.json", "forward_trades_gen3.json"):
            st = load(d / name, {})
            for bucket in ("pending", "open"):
                for item in st.get(bucket, []) or []:
                    sym = item.get("symbol")
                    if sym in markets and sym not in ft:
                        ft.append(sym)
    prio = [m for m in ft if m not in ("KRW-USDT", "KRW-USDC")]
    snap = load(STATE / "market_history.json", {}).get("prev_snapshot", {})
    turn = sorted(((v.get("vol_억", 0) or 0, m) for m, v in snap.items() if m in markets), reverse=True)
    for _v, m in turn:
        if m in ("KRW-USDT", "KRW-USDC") or m in prio:
            continue
        prio.append(m)
        if len(prio) >= 72:
            break
    return prio[:80], len(ft)


def simulate(markets, prio, start, n_requests, new_code):
    """한 회차 시뮬 — 반환(unique, duplicate, missing, skipped, walked)."""
    n = len(markets)
    done = set(prio) if new_code else set()
    fetched = set(prio)
    dup = 0
    idx = start
    skipped = walked = 0
    req = len(prio)              # 우선 감시 요청
    for m in prio:               # 우선 감시에서 실패한 종목은 없는 것으로 본다(측정 회차 오류 0)
        done.add(m)
    while req < n_requests and (fetched or True):
        if len(done) >= n:
            break
        if walked >= 3 * n:
            break
        m = markets[idx % n]
        idx += 1
        walked += 1
        if new_code and m in done:
            skipped += 1
            continue
        if m in fetched and not new_code:
            dup += 1
        fetched.add(m)
        done.add(m)
        req += 1
    missing = sorted(set(markets) - fetched)
    return dict(unique=len(fetched), duplicate=dup, missing=len(missing), skipped=skipped,
                requests=req)


def main() -> int:
    c = sqlite3.connect(f"file:{STATE / 'upbit_1m.db'}?mode=ro", uri=True)
    db_markets = [r[0] for r in c.execute("select distinct market from candles_1m order by market")]
    # check.sh 의 all_markets 는 **거래소가 지금 고지한 KRW 마켓**이다(상폐 KRW-SOPH·KRW-ZIL 제외).
    snap_all = load(STATE / "market_history.json", {}).get("prev_snapshot", {})
    markets = [m for m in db_markets if m in snap_all] or db_markets
    prio, n_ft = priority_list(markets)
    cur = load(STATE / "collector_cursor.json", {})
    n_req = int(cur.get("last_api_candle_requests") or 0)
    budget = n_req if n_req else len(prio) + int(cur.get("last_batch_processed", 225))

    old, new = [], []
    for s in range(len(markets)):
        old.append(simulate(markets, prio, s, budget, False))
        new.append(simulate(markets, prio, s, budget, True))

    def agg(rows, k):
        v = [r[k] for r in rows]
        return dict(min=min(v), max=max(v), mean=round(sum(v) / len(v), 2),
                    median=sorted(v)[len(v) // 2])

    res = dict(
        checked_at=datetime.now(KST).isoformat(timespec="seconds"),
        n_markets=len(markets), n_db_markets=len(db_markets), priority=len(prio), priority_from_ft=n_ft,
        request_budget=budget,
        budget_source=("collector_cursor.last_api_candle_requests(22차 신규 기록)" if n_req
                       else "last_batch_processed + priority"),
        cursor_now=dict(next_idx=cur.get("next_idx"), last_unique_fetched=cur.get("last_unique_fetched"),
                        last_dedup_skipped=cur.get("last_dedup_skipped"),
                        last_api_candle_requests=cur.get("last_api_candle_requests"),
                        last_run_at=cur.get("last_run_at")),
        before=dict(unique=agg(old, "unique"), duplicate=agg(old, "duplicate"),
                    missing=agg(old, "missing")),
        after=dict(unique=agg(new, "unique"), duplicate=agg(new, "duplicate"),
                   missing=agg(new, "missing"), skipped=agg(new, "skipped")),
        delta=dict(unique_mean=round(agg(new, "unique")["mean"] - agg(old, "unique")["mean"], 2),
                   duplicate_mean=round(agg(old, "duplicate")["mean"] - agg(new, "duplicate")["mean"], 2),
                   missing_mean=round(agg(old, "missing")["mean"] - agg(new, "missing")["mean"], 2)),
        api_requests_saved_per_round=agg(old, "duplicate")["mean"],
        caveat=("[근사] 우선 감시 목록은 state/market_history.json 의 prev_snapshot 거래대금 순위로 "
                "재구성했다(실행 시점의 실시간 ticker 순위와 다를 수 있다). 실패 종목 0 가정은 "
                "최근 회차 fetch_log 오류 0 과 일치한다."),
        measured=load(STATE / "collector_cursor.json", {}),
        note=("수정 전 실측(21차 감사): 72+225=297요청·고유 253·중복 44·누락 49. "
              "수정 후 실측: collector_cursor.json 의 last_unique_fetched·last_dedup_skipped."),
    )
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
