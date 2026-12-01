#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/coverage_audit_upbit.py — P0-2 전체 마켓(302) → DEV 24종목 커버리지 원장(읽기 전용).

무엇을 하나
  업비트 1분봉 DB(`upbit_1m.db`)의 **전체 KRW 마켓**에서 출발해, 자동연구 원장
  (`research_panel`의 DEV 구간)에 실제로 도달한 종목 수를 **단계별로** 센다.

      ① DB에 있는 KRW 마켓
      ② 수집 성공(fetch_log status='ok')
      ③ DEV 기간에 봉이 1개 이상 있는 종목
      ④ DEV 기간에 **121분(122봉) 연속** 구간이 있는 종목(특징 60봉 + 전방 60분 라벨)
      ⑤ 급등/후보 판정 가능(패널 행 ≥1: 가격·거래대금·세션 기본 필터 통과)
      ⑥ 원장에 실제로 적재된 DEV 종목 수(저장된 research_panel과 대조)

  각 단계에서 탈락한 종목과 사유를 종목 단위로 남기고, 단계별 수치를 JSON·마크다운으로 낸다.
  또한 저장된 DEV 패널 행을 같은 코드(`auto_researcher.panel_rows`)로 **재계산해 대조**한다
  (행 수·(종목,봉) 일치). 불일치가 있으면 숨기지 않고 그대로 보고한다.

원칙
  * 업비트 운영 DB와 연구 원장 모두 `mode=ro`로만 연다(쓰기 0건).
  * 화면에 보이는 숫자는 전부 이 스크립트가 방금 센 값이다. 저장된 값이 없으면 `null`.

사용
  python3 research/coverage_audit_upbit.py
  python3 research/coverage_audit_upbit.py --json research/coverage_audit_20261119.json
"""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np

RESEARCH = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RESEARCH))
import auto_researcher as AR   # noqa: E402  (패널 생성 규칙을 그대로 재사용)
import online_evaluator as OE  # noqa: E402

UP_DB = AR.MARKETS["UP"]["db"]
LEDGER = Path("<WORKSPACE>/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db")
DEV_DAYS_MIN = 122          # 특징 60봉 + 전방 60봉 + 1


def iso_day(ts):
    """UTC 초 → 'YYYY-MM-DD HH:MM' (KST 표기는 리포트에서 +9h로 쓴다)."""
    return AR._dt.datetime.fromtimestamp(int(ts), AR._dt.timezone.utc).strftime("%Y-%m-%d %H:%M")


def load_bars(db):
    c = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
    rows = c.execute(
        "select market, ts_utc, open, high, low, close, volume from candles_1m"
        " order by market, ts_utc").fetchall()
    fetch = {r[0]: (r[1], r[2], r[3]) for r in c.execute(
        "select market, status, candles_saved, error_msg from fetch_log")}
    c.close()
    by = defaultdict(list)
    arr = defaultdict(list)
    for m, ts, o, h, l, cl, v in rows:
        ep = int(AR._dt.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S")
                 .replace(tzinfo=AR._dt.timezone.utc).timestamp())
        by[m].append(ep)
        arr[m].append((m, ep, o, h, l, cl, v))
    return by, arr, fetch


def labelable(ts, lo, hi):
    """DEV 구간 안에 '특징 60봉 + 전방 60분 라벨'이 성립하는 봉이 있는가.

    `auto_researcher.panel_rows`와 같은 조건을 쓴다: 같은 연속구간(간격≤90s) 길이 Ls≥122,
    인덱스 [60, Ls-61] 안에서만 라벨이 확정된다. 구간이 DEV 경계를 걸치면 경계 안쪽만 세므로
    단순 '연속 122봉'보다 정확하다(예: KRW-TRUST).
    """
    arr = np.asarray(ts, dtype=np.int64)
    for s0, e0 in OE.segments(arr):
        Ls = e0 - s0
        if Ls < DEV_DAYS_MIN:
            continue
        f = max(60, int(np.searchsorted(arr[s0:e0], lo, "left")))
        l = min(Ls - 1 - 60, int(np.searchsorted(arr[s0:e0], hi, "right")) - 1)
        if l >= f:
            return True
    return False


def max_run(ts, lo, hi):
    best = cur = 0
    prev = None
    for t in ts:
        if t < lo or t >= hi:
            continue
        cur = cur + 1 if (prev is not None and t - prev == 60) else 1
        best = max(best, cur)
        prev = t
    return best


def dev_window(c):
    d0 = int(AR.meta_get(c, "UP", "dev_day_i_start", 0))
    d1 = int(AR.meta_get(c, "UP", "dev_day_i_end", 0))
    return AR.day_start_ts("UP", d0), AR.day_start_ts("UP", d1 + 1), d0, d1


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=str(RESEARCH / "coverage_audit_20261119.json"))
    a = ap.parse_args(argv)
    lc = sqlite3.connect("file:%s?mode=ro" % LEDGER, uri=True)
    lo, hi, di0, di1 = dev_window(lc)
    stored = {(s, t) for s, t in lc.execute(
        "select symbol, bar_ts from research_panel where market='UP' and day_i between ? and ?",
        (di0, di1))}
    stored_syms = {s for s, _ in stored}
    panel_total = lc.execute("select count(*) from research_panel where market='UP'").fetchone()[0]
    panel_syms_all = {r[0] for r in lc.execute("select distinct symbol from research_panel where market='UP'")}
    lc.close()

    by, arr, fetch = load_bars(UP_DB)
    all_syms = sorted(by)
    stages = []
    stages.append(dict(stage="① DB의 KRW 마켓", n=len(all_syms),
                       note="candles_1m distinct market (전부 KRW- 접두)"))
    ok = [m for m in all_syms if fetch.get(m, ("",))[0] == "ok"]
    stages.append(dict(stage="② 수집 성공(fetch_log ok)", n=len(ok),
                       note="실패·미등록: %s" % [m for m in all_syms if m not in ok]))
    any_bar = [m for m in all_syms if any(lo <= t < hi for t in by[m])]
    stages.append(dict(stage="③ DEV 기간 봉 있음", n=len(any_bar),
                       note="DEV %s~%s (UTC)" % (iso_day(lo), iso_day(hi - 60))))
    runs = {m: max_run(by[m], lo, hi) for m in all_syms}
    cont = [m for m in all_syms if labelable(by[m], lo, hi)]
    stages.append(dict(stage="④ DEV 라벨 가능(122봉 연속)", n=len(cont),
                       note="같은 연속구간(간격≤90s) Ls≥122, 인덱스 60~Ls-61 ∩ DEV"))

    # ⑤ 재계산: auto_researcher.panel_rows (같은 코드·같은 정의)
    cfg = OE.CFG["UP"]
    dopen = AR.day_open_map(op := sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True),
                            "UP", lo - 3600, hi)
    recomputed = {}
    reason = {}
    for m in all_syms:
        A = AR.to_arrays(np.array(arr[m], dtype=object))
        try:
            rows = AR.panel_rows("UP", m, A, lo, hi - 60, dopen)
        except Exception as exc:                      # noqa: BLE001 - 감사는 예외도 기록
            rows = []
            reason[m] = "error:%r" % exc
        recomputed[m] = rows
    op.close()
    can = [m for m in all_syms if recomputed[m]]
    stages.append(dict(stage="⑤ 패널 행 ≥1(가격·거래대금·세션 통과)", n=len(can),
                       note="가격 ≥%.0f원, 60분 거래대금 ≥%.0f원(log1p f12), 세션 24h" %
                            (cfg["noise"], cfg["floor"])))
    stages.append(dict(stage="⑥ 저장된 DEV 패널 종목", n=len(stored_syms),
                       note="research_panel day_i %d~%d" % (di0, di1)))

    recomputed_keys = {(m, int(r[2])) for m, rows in recomputed.items() for r in rows}
    agree = recomputed_keys == stored
    detail = []
    for m in all_syms:
        if m in stored_syms:
            why = "적재됨"
        elif m not in cont:
            why = "DEV 기간 봉 없음" if runs[m] == 0 else "라벨 가능 122봉 구간 없음"
        elif not recomputed[m]:
            why = "기본 필터 탈락(가격 또는 60분 거래대금)"
        else:
            why = "재계산에는 행이 있으나 저장본에 없음(불일치)"
        detail.append(dict(symbol=m, dev_bars=sum(1 for t in by[m] if lo <= t < hi),
                           max_run=runs[m], recomputed_rows=len(recomputed[m]),
                           stored_dev_rows=sum(1 for s, _ in stored if s == m),
                           fetch_status=fetch.get(m, (None,))[0], reason=why))
    sums = Counter(d["reason"] for d in detail)
    mr = [runs[m] for m in all_syms]
    buckets = Counter()
    for v in mr:
        if v == 0:
            buckets["0"] += 1
        elif v < 60:
            buckets["1~59"] += 1
        elif v < 122:
            buckets["60~121"] += 1
        elif v < 300:
            buckets["122~299"] += 1
        else:
            buckets["300+"] += 1
    dev_minutes = (hi - lo) // 60
    cov = sorted((sum(1 for t in by[m] if lo <= t < hi) / dev_minutes) for m in all_syms)
    cont_stats = dict(expected_minutes=dev_minutes,
                      coverage_pct=dict(median=round(100 * cov[len(cov) // 2], 2),
                                        p90=round(100 * cov[int(len(cov) * 0.9)], 2),
                                        max=round(100 * cov[-1], 2), min=round(100 * cov[0], 2)),
                      max_run_buckets=dict(buckets),
                      max_run_median=int(sorted(mr)[len(mr) // 2]))
    for d in detail:
        if d["reason"] == "라벨 가능 122봉 구간 없음":
            d["reason_detail"] = "최장 연속 %d봉" % d["max_run"]
        elif d["reason"] == "기본 필터 탈락(가격 또는 60분 거래대금)":
            d["reason_detail"] = "연속 %d봉은 있으나 가격<%.0f원 또는 60분 거래대금<%.0f원" % (
                d["max_run"], cfg["noise"], cfg["floor"])
    doc = dict(
        purpose="P0-2 업비트 302 마켓 → DEV 24종목 커버리지 단계별 원장(읽기 전용 재계산)",
        dev_window=dict(day_i=[di0, di1], start_utc=iso_day(lo), end_utc=iso_day(hi - 60)),
        stages=stages,
        recompute_check=dict(stored_rows=len(stored), recomputed_rows=len(recomputed_keys),
                             stored_symbols=len(stored_syms), recomputed_symbols=len(can),
                             keys_equal=bool(agree),
                             only_stored=sorted(stored - recomputed_keys)[:20],
                             only_recomputed=sorted(recomputed_keys - stored)[:20]),
        panel_total_all_days=panel_total, panel_symbols_all_days=len(panel_syms_all),
        reason_counts=dict(sums), continuity=cont_stats,
        filter=dict(price_min=cfg["noise"], turnover_60m_min=cfg["floor"], session=cfg["sess"]),
        hot_symbols=
            dict(research_path_uses_all_symbols=True,
                 note="auto_researcher는 symbols_of()(=전체 distinct market)와 read_rows(key=None)"
                      "(=전체 종목)로 패널을 만든다. hot_symbols()는 forward_tracker의 실시간 신호"
                      " 스캔 순서에만 쓰이고 연구 표본 선택에는 쓰이지 않는다."),
        symbols=detail)
    Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    for s in stages:
        print("%-28s %3d  %s" % (s["stage"], s["n"], s["note"]))
    print("재계산 대조: 저장 %d행/%d종목 · 재계산 %d행/%d종목 · 일치 %s"
          % (len(stored), len(stored_syms), len(recomputed_keys), len(can), agree))
    print("탈락 사유:", dict(sums))
    print("saved", a.json)
    return 0 if agree else 2


if __name__ == "__main__":
    sys.exit(main())
