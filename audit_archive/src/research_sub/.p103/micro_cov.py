#!/usr/bin/env python3
"""P101 변동성 감시 · UP 마이크로구조 커버리지 실측 (읽기 전용)."""
import json, sqlite3, statistics as st
from datetime import datetime, timedelta, timezone

BASE = "<WORKSPACE>"
MIC = f"{BASE}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db"
LIVE = f"{BASE}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db"
KST = timezone(timedelta(hours=9))


def iso(ts):
    return datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S")


def main():
    c = sqlite3.connect(f"file:{MIC}?mode=ro", uri=True)
    q = lambda s, a=(): c.execute(s, a).fetchall()

    rows = q("select count(*) from micro_5m")[0][0]
    markets = q("select count(distinct market) from micro_5m")[0][0]
    buckets = [r[0] for r in q("select distinct ts from micro_5m order by ts")]
    runs = q("select run_ts,bucket_ts,elapsed_ms,n_ob,n_tick_ok,n_tick_fail,n_rows,budget_hit,note from micro_runs order by run_ts")

    # 결측 행 (market,bucket) 조합
    cells = q("select count(*) from micro_5m")[0][0]
    print("rows", rows, "cells", cells, "markets", markets, "buckets", len(buckets))

    diffs = [buckets[i + 1] - buckets[i] for i in range(len(buckets) - 1)]
    hist = {}
    for d in diffs:
        k = f"{d//60}m{d%60:02d}s"
        hist[k] = hist.get(k, 0) + 1
    span_min = (buckets[-1] - buckets[0]) / 60
    print("span_min", span_min, "buckets", len(buckets), "expected@5min", int(span_min // 5) + 1)
    print("gap hist", dict(sorted(hist.items(), key=lambda x: -x[1])))

    # 5분 격자 결측 (첫 버킷 기준 5분 격자)
    grid = set(range(buckets[0], buckets[-1] + 1, 300))
    have = set(buckets)
    # 각 버킷을 5분 격자에 스냅(가장 가까운 300초 배수)해 격자 커버 판정
    snapped = set(min(grid, key=lambda g: abs(g - b)) for b in buckets)
    missing_grid = sorted(grid - snapped)
    print("grid points", len(grid), "covered", len(snapped), "missing", len(missing_grid))
    if missing_grid:
        print("missing sample", [iso(x) for x in missing_grid[:10]])
    # 큰 공백
    big = [(iso(buckets[i]), iso(buckets[i + 1]), diffs[i]) for i in range(len(diffs)) if diffs[i] > 600]
    print("gaps>10min", len(big), big[:10])

    # 수신 지연 (run_ts - bucket_ts)
    lags = [(r[0] - r[1]) for r in runs]
    lags_s = sorted(lags)
    print("lag n", len(lags_s), "min", lags_s[0], "p50", lags_s[len(lags_s)//2], "p90", lags_s[int(len(lags_s)*.9)],
          "max", lags_s[-1])
    # 저장 완료 시각 = run_ts + elapsed_ms
    fin = sorted(((r[0] + r[2] / 1000.0) - r[1]) for r in runs)
    print("save-finish lag p50", round(fin[len(fin)//2], 1), "p90", round(fin[int(len(fin)*.9)], 1), "max", round(fin[-1], 1))

    # 필드 채움률
    fields = ["bar_top5_bp", "bar_all_bp", "spread_bp10", "bid_depth5_krw", "bid_conc5_bp",
              "buy_ratio_bp", "net_buy_krw", "n_trades", "tick_span_s"]
    fill = {}
    for f in fields:
        n = q(f"select count({f}) from micro_5m")[0][0]
        fill[f] = round(100 * n / rows, 2)
    print("fill%", fill)
    # 버킷별 tick 커버 종목수
    per = q("select ts, count(buy_ratio_bp), count(bar_top5_bp) from micro_5m group by ts order by ts")
    ticks = [p[1] for p in per]
    print("tick markets/bucket: min", min(ticks), "p50", st.median(ticks), "max", max(ticks))
    print("ob markets/bucket: min", min(p[2] for p in per), "max", max(p[2] for p in per))
    # budget_hit, tick_fail
    print("budget_hit runs", sum(1 for r in runs if r[7]), "runs", len(runs))
    print("tick_fail total", sum(r[5] for r in runs))

    # tick_span_s 분포 (창 절단)
    sp = [r[0] for r in q("select tick_span_s from micro_5m where tick_span_s is not null")]
    sp.sort()
    print("tick_span_s n", len(sp), "p10", sp[int(len(sp)*.1)], "p50", sp[len(sp)//2], "p90", sp[int(len(sp)*.9)],
          "share<300", round(100*sum(1 for x in sp if x < 300)/len(sp), 1))

    # 1분봉 수신 지연 비교 (같은 구간)
    b = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    bl = [r for r in b.execute("select bar_ts, received_at from bar_receipts where bar_ts>=? and bar_ts<=?",
                               (buckets[0], buckets[-1]))]
    blag = sorted([(rc - bt) for bt, rc in bl if rc])
    print("bar receipt lag n", len(blag), "p50", blag[len(blag)//2], "p90", blag[int(len(blag)*.9)], "max", blag[-1])

    out = {
        "rows": rows, "cells": cells, "markets": markets, "buckets": len(buckets),
        "first_bucket": iso(buckets[0]), "last_bucket": iso(buckets[-1]), "span_min": span_min,
        "gap_hist": dict(sorted(hist.items(), key=lambda x: -x[1])),
        "grid_missing": len(missing_grid), "gaps_gt10min": len(big),
        "lag": {"n": len(lags_s), "min": lags_s[0], "p50": lags_s[len(lags_s)//2],
                "p90": lags_s[int(len(lags_s)*.9)], "max": lags_s[-1]},
        "save_finish_lag": {"p50": round(fin[len(fin)//2], 1), "p90": round(fin[int(len(fin)*.9)], 1), "max": round(fin[-1], 1)},
        "fill_pct": fill,
        "tick_markets_per_bucket": {"min": min(ticks), "p50": st.median(ticks), "max": max(ticks)},
        "ob_markets_per_bucket": {"min": min(p[2] for p in per), "max": max(p[2] for p in per)},
        "budget_hit_runs": sum(1 for r in runs if r[7]), "runs": len(runs),
        "tick_fail_total": sum(r[5] for r in runs),
        "tick_span": {"p10": sp[int(len(sp)*.1)], "p50": sp[len(sp)//2], "p90": sp[int(len(sp)*.9)],
                      "share_lt300": round(100*sum(1 for x in sp if x < 300)/len(sp), 1)},
        "bar_receipt_lag": {"n": len(blag), "p50": blag[len(blag)//2], "p90": blag[int(len(blag)*.9)], "max": blag[-1]},
        "per_bucket_sample": [{"ts": iso(p[0]), "tick": p[1], "ob": p[2]} for p in per[:3]] + [{"ts": iso(p[0]), "tick": p[1], "ob": p[2]} for p in per[-3:]],
    }
    json.dump(out, open(f"{BASE}/research/.p103/micro_coverage.json", "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
