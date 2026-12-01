#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/collector_audit_20261120.py — 21차 §8-A/B/C 운영 수치 감사(실측).

§8-A 우선수집 72 + 순환 231 의 **고유/중복/누락**과 회차당 실제 API 요청 수.
      · 우선 목록은 check.sh 와 같은 규칙(전진검증 장부 pending/open → 24h 거래대금 상위, 최대 72/80)
      · 순환은 collector_cursor.next_idx 에서 231개
      · 두 회차(현재 + 다음 커서)를 계산해 '언제 302종목이 다 도는가'를 보인다.
§8-B 회차 실행시간 분포(P50/P95/P99) · DB 잠금(rc=2) 이력 · 429 계측 여부.
§8-C HOLD/DEV 독립성: holdout_history · holdout_ledger · 세대별 DEV/HOLD.

출력: research/collector_audit_20261120.json
사용: python3 research/collector_audit_20261120.py
"""
from __future__ import annotations

import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
UP = WS / "scheduled-actions" / "📈-업비트-모의투자-분석"
CHK = UP / "check.sh"
STATE = UP / "state"
LEDGER = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
GRADE = WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
OUT = WS / "research" / "collector_audit_20261120.json"
KST = timezone(timedelta(hours=9))


def load(p, default):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def pct(v, q):
    if not v:
        return None
    s = sorted(v)
    k = (len(s) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(s) - 1)
    return round(s[lo] + (s[hi] - s[lo]) * (k - lo), 2)


def main() -> int:
    db = STATE / "upbit_1m.db"
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    markets = [r[0] for r in c.execute("select distinct market from candles_1m order by market")]
    n_markets = len(markets)

    # ── §8-A 한 회차 선택 계산 (check.sh 규칙 재현)
    ft_priority = []
    for name in ("forward_trades.json", "forward_trades_gen2.json", "forward_trades_gen3.json",
                 "forward_trades_kr_s16.json", "forward_trades_kr_vcp.json"):
        for d in (STATE, GRADE):
            st = load(d / name, {})
            for bucket in ("pending", "open"):
                for item in st.get(bucket, []) or []:
                    sym = item.get("symbol")
                    if sym in markets and sym not in ft_priority:
                        ft_priority.append(sym)
    hist = load(STATE / "market_history.json", {})
    snap = hist.get("prev_snapshot", {})
    turn = sorted(((v.get("vol_억", 0) or 0, m) for m, v in snap.items() if m in markets), reverse=True)
    prio = [m for m in ft_priority if m not in ("KRW-USDT", "KRW-USDC")]
    n_ft = len(prio)
    for _v, m in turn:
        if m in ("KRW-USDT", "KRW-USDC") or m in prio:
            continue
        prio.append(m)
        if len(prio) >= 72:
            break
    prio = prio[:80]
    cur = load(STATE / "collector_cursor.json", {})
    idx = int(cur.get("next_idx", 0)) % n_markets
    runs = []
    idx_sim = idx
    for k in range(2):
        circular = [markets[(idx_sim + i) % n_markets] for i in range(231)]
        u = set(prio) | set(circular)
        runs.append(dict(run=k + 1, cursor_start=idx_sim,
                         priority=len(prio), circular=len(circular),
                         candle_requests=len(prio) + len(circular),
                         unique_markets=len(u), duplicate_requests=len(prio) + len(circular) - len(u),
                         missing_markets=n_markets - len(u)))
        idx_sim = (idx_sim + 231) % n_markets
    both = set(prio) | {markets[(idx + i) % n_markets] for i in range(231)} | {
        markets[(idx + 231 + i) % n_markets] for i in range(231)}

    # ── §8-B 회차 시간 분포
    durs, states = [], []
    for line in (STATE / "check_heartbeat.log").read_text().splitlines():
        p = line.split("\t")
        if len(p) >= 3 and p[2].endswith("s"):
            try:
                durs.append(float(p[2][:-1]))
            except ValueError:
                pass
            states.append((p[0], p[1]))
    rc2 = [s for s in states if s[1].startswith("rc=")]
    last100 = durs[-100:]
    after_fix = [s for s in states if s[0] >= "2026-11-20 09:44"]
    rc2_after = [s for s in after_fix if s[1].startswith("rc=")]
    chk_txt = CHK.read_text(encoding="utf-8").splitlines()
    lock_lines = [i + 1 for i, ln in enumerate(chk_txt)
                  if "timeout=30.0" in ln or "busy_timeout" in ln]

    # ── §8-C HOLD 독립성
    lc = sqlite3.connect(f"file:{LEDGER}?mode=ro", uri=True)
    meta = dict(lc.execute("select key,value from research_meta where market='UP'"))
    hold_hist = json.loads(meta.get("holdout_history", "[]"))
    ho_rows = lc.execute("select count(*) from holdout_ledger").fetchone()[0]
    gens = [dict(zip([d[1] for d in lc.execute("pragma table_info(research_generations)")], r))
            for r in lc.execute("select * from research_generations order by gen")]
    runs_db = [list(r) for r in lc.execute(
        "select run_key,started_at,n_tested,n_passed from research_runs order by started_at")]
    ivus = []
    for g in gens:
        ivus.append(dict(generation_id=g["generation_id"], dev=[g["dev_start"], g["dev_end"]],
                         hold=[g["hold_start"], g["hold_end"]],
                         hold_days_reused=[h for pair in hold_hist for h in pair
                                           if g["hold_start"] and g["hold_start"] <= h <= g["hold_end"]]))

    res = dict(
        checked_at=datetime.now(KST).isoformat(timespec="seconds"),
        seck_a=dict(
            n_markets=n_markets,
            priority_targets=len(prio), priority_from_ft=n_ft,
            circular_batch=231,
            runs=runs,
            unique_over_two_runs=len(both), missing_over_two_runs=n_markets - len(both),
            api_requests_per_run=dict(
                candle=len(prio) + 231,
                market_all=1, ticker=1,
                orderbook="0~1 (진입 후보가 있을 때만)",
                total="약 305~306 (+ 우선감시는 ft_priority 최대 80까지)",
            ),
            duplicate_note=("우선 72종목 중 일부는 24h 거래대금 상위라 순환 231에도 들어간다 → "
                            "회차 안에서 같은 마켓을 두 번 조회(같은 분 봉을 두 번 받음, INSERT OR IGNORE 로 중복 저장 0)"),
            source=dict(cursor="state/collector_cursor.json", turnover="state/market_history.json(prev_snapshot)",
                        ft_ledger=[str((GRADE / n).relative_to(WS)) for n in
                                   ("forward_trades.json", "forward_trades_gen2.json",
                                    "forward_trades_gen3.json")]),
        ),
        seck_b=dict(
            n_runs=len(durs), last100=dict(p50=pct(last100, .50), p95=pct(last100, .95),
                                           p99=pct(last100, .99), max=max(last100) if last100 else None),
            all_runs=dict(p50=pct(durs, .50), p95=pct(durs, .95), p99=pct(durs, .99),
                          max=max(durs) if durs else None),
            rc_events=rc2[-10:], n_rc_events=len(rc2),
            rc_after_fix=rc2_after, n_rc_after_0920=len([s for s in states if s[0] >= "2026-11-20 09:20"]),
            db_lock=dict(
                incident="2026-11-20 09:43:48 rc=2 (51초)",
                cause="수집기·백필 동시 쓰기 → SQLite 기본 0초 잠금 대기로 즉시 실패",
                fix_lines=lock_lines,
                fix="sqlite3.connect(DB_PATH, timeout=30.0) + PRAGMA busy_timeout=15000 (check.sh %s행)"
                    % ",".join(str(x) for x in lock_lines),
                recurrence_after_fix=len(rc2_after),
            ),
            api_429=dict(
                collector_counter="없음 — check.sh 는 429를 별도 계수하지 않는다",
                measured="[unmeasured] (수집기 429 건수)",
                backfill="upbit_backfill.py api.n_429=0 (전체기간 백필 302마켓)",
                fetch_log_errors=sqlite3.connect(f"file:{db}?mode=ro", uri=True).execute(
                    "select count(*) from fetch_log where status!='ok'").fetchone()[0],
            ),
        ),
        seck_c=dict(
            dev=[meta.get("dev_start"), meta.get("dev_end")],
            hold=[meta.get("hold_start"), meta.get("hold_end")],
            holdout_history=hold_hist, holdout_ledger_rows=ho_rows,
            generations=ivus,
            classification=[
                dict(day="2026-11-18", status="re-used",
                     why="DEV(11-09~11-18)에 포함. 과거 홀드아웃 이력(holdout_history)에 11-18이 있어 "
                         "독립 최초 검증 자료가 아니다."),
                dict(day="2026-11-19", status="re-used",
                     why="현 HOLD 이지만 holdout_history 에 이미 기록되어 있고 holdout_ledger 는 0행 — "
                         "어떤 규칙도 이 날로 OOS 평가되지 않았다."),
                dict(day="2026-11-20", status="future(미성숙)",
                     why="아직 진행 중. 11-21 00:30 이후 완결되면 첫 순수 미래 HOLD 후보."),
            ],
        ),
    )
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
