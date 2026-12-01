#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GPT 0848 item 2: 체결강도 수집률 하락 원인 + 급등 종목 결측 집중 여부.

- micro_runs/micro_5m(mode=ro)로 회차별 수집률·예산 도달·시간대 분포를 실측.
- 결측을 두 종류로 분리한다: ① 상위 100 대상인데 못 받은 꼬리(예산) ② 애초에 대상이 아닌 202종목.
- +5% 사건 직전 버킷에서 결측이 더 많은지(선택편향 방향)를 교차표로 본다.
출력: research/.gpt0848_micro/collection_result.json
"""
import json
import os
import pickle
import sqlite3
from datetime import datetime, timezone, timedelta

import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
DB = 'file:<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db?mode=ro'
OUT = os.path.join(BASE, 'collection_result.json')
KST = timezone(timedelta(hours=9))


def kst(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime('%Y-%m-%d %H:%M')


def main():
    c = sqlite3.connect(DB, uri=True)
    runs = pd.read_sql_query('select run_ts,bucket_ts,elapsed_ms,n_ob,n_tick_ok,n_tick_fail,'
                             'n_rows,budget_hit,note from micro_runs order by bucket_ts', c)
    c.close()
    runs['dt'] = pd.to_datetime(runs.bucket_ts, unit='s', utc=True).dt.tz_convert(KST)
    runs['hour'] = runs.dt.dt.strftime('%m-%d %H')
    runs['ok_pct'] = runs.n_tick_ok / 100.0 * 100
    full = runs[runs.n_tick_ok > 0]
    out = {'runs': int(len(runs)), 'span_kst': [kst(runs.bucket_ts.min()), kst(runs.bucket_ts.max())],
           'definition': ('체결강도 수집률 = n_tick_ok / 100 (당일 거래대금 상위 100종목 대상). '
                          'n_tick_ok=0 회차는 06:00·08:30 창의 의도적 호가전용(--skip-ticks) 회차다.')}
    out['overall'] = dict(runs=int(len(runs)), active_runs=int(len(full)),
                          mean_ok=round(float(full.n_tick_ok.mean()), 2),
                          median_ok=float(full.n_tick_ok.median()),
                          mean_ok_pct=round(float(full.ok_pct.mean()), 2),
                          budget_hit_runs=int(full.budget_hit.sum()),
                          budget_hit_pct=round(float(full.budget_hit.mean()) * 100, 1),
                          mean_ok_when_budget=round(float(full[full.budget_hit == 1].n_tick_ok.mean()), 2),
                          mean_ok_when_no_budget=round(float(full[full.budget_hit == 0].n_tick_ok.mean()), 2),
                          fail_total=int(full.n_tick_fail.sum()),
                          rounds_under_90=int((full.n_tick_ok < 90).sum()),
                          rounds_full_100=int((full.n_tick_ok == 100).sum()),
                          elapsed_p50_s=round(float(full.elapsed_ms.median()) / 1000, 2),
                          elapsed_p90_s=round(float(full.elapsed_ms.quantile(0.9)) / 1000, 2))
    # 최근 24h / 6h
    for win, hrs in (('last24h', 24), ('last6h', 6)):
        cut = runs.bucket_ts.max() - hrs * 3600
        s = full[full.bucket_ts >= cut]
        out[win] = dict(runs=int(len(s)), mean_ok=round(float(s.n_tick_ok.mean()), 2),
                        mean_ok_pct=round(float(s.ok_pct.mean()), 2),
                        min_ok=int(s.n_tick_ok.min()), max_ok=int(s.n_tick_ok.max()),
                        budget_hit_pct=round(float(s.budget_hit.mean()) * 100, 1))
    out['hourly'] = [dict(hour=h, runs=int(len(s)), mean_ok=round(float(s.n_tick_ok.mean()), 1),
                          budget_hit_pct=round(float(s.budget_hit.mean()) * 100, 0))
                     for h, s in full.groupby('hour')][-30:]
    # 어떤 종목이 빠지는가: 버킷별로 결측인 종목의 거래대금 순위
    c = sqlite3.connect(DB, uri=True)
    m = pd.read_sql_query('select market,ts,spread_bp10,bar_top5_bp,buy_ratio_bp,n_trades,tick_span_s'
                          ' from micro_5m', c)
    c.close()
    m['has_tick'] = m.buy_ratio_bp.notna()
    out['rows'] = dict(total=int(len(m)), tick=int(m.has_tick.sum()),
                       tick_pct=round(float(m.has_tick.mean()) * 100, 2),
                       buckets=int(m.ts.nunique()), markets=int(m.market.nunique()))
    # 패널(진입가능 행)에서 상위100 안/밖 × 확보/결측 교차표
    d = pickle.load(open(os.path.join(BASE, '..', '.p107_micro', 'dataset.pkl'), 'rb'))
    d = d[~d['is_stable'].astype(bool)]
    d = d[d['px'].notna() & d['fmax_1800'].notna()].copy()
    d['rank'] = d.groupby('ts')['turn_30m'].rank(ascending=False, method='first')
    d['in_top100'] = (d['rank'] <= 100).astype(int)
    d['has_tick'] = d.buy_ratio.notna().astype(int)
    tab = {}
    for k, s in d.groupby(['in_top100', 'has_tick']):
        tab['top100=%d/has_tick=%d' % k] = dict(
            rows=int(len(s)), markets=int(s.market.nunique()),
            event5_rate=round(float((s.fmax_1800 >= 0.05).mean()), 4),
            event3_rate=round(float((s.fmax_1800 >= 0.03).mean()), 4),
            median_turn_30m_krw=float(np.nanmedian(s.turn_30m)))
    out['top100_crosstab'] = tab
    # 사건 직전 버킷의 결측률: +5% 사건이 시작된 버킷에서 그 종목이 체결강도를 갖고 있었나
    ev = d[(d.fmax_1800 >= 0.05)]
    out['event_rows'] = dict(
        n=int(len(ev)), has_tick_pct=round(float(ev.has_tick.mean()) * 100, 2),
        in_top100_pct=round(float(ev.in_top100.mean()) * 100, 2),
        base_has_tick_pct=round(float(d.has_tick.mean()) * 100, 2))
    # 거래대금 순위 구간별 수집률(상위 300 중)
    r = d[d['rank'] <= 300].copy()
    r['bucket_rank'] = pd.cut(r['rank'], [0, 50, 83, 100, 150, 200, 300],
                              labels=['1-50', '51-83', '84-100', '101-150', '151-200', '201-300'])
    out['coverage_by_rank'] = {
        str(k): dict(rows=int(len(s)), tick_pct=round(float(s.has_tick.mean()) * 100, 1),
                     event5_rate=round(float((s.fmax_1800 >= 0.05).mean()), 4))
        for k, s in r.groupby('bucket_rank', observed=True)}
    json.dump(out, open(OUT, 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ('runs', 'span_kst', 'overall', 'last24h', 'last6h',
                                          'rows', 'top100_crosstab', 'event_rows',
                                          'coverage_by_rank')}, ensure_ascii=False, indent=1))


if __name__ == '__main__':
    main()
