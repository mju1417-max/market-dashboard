#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GPT 0848 item 1-b: GEN3/ZVOL 실거래 신호에 미시구조를 결합했을 때의 손익 변화.

- 원장: scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_{gen3,zvol}.json (읽기 전용)
- 미시구조: state/upbit_micro.db micro_5m (mode=ro). 신호 진입 5분 전~0초 사이 마지막 스냅숏만 쓴다.
- pnl_pct 는 총손익(비용 전)이므로 roundtrip_cost_pct 를 빼서 순손익으로 본다.
출력: research/.gpt0848_micro/signal_overlay.json
"""
import json
import os
import sqlite3

import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
ST = '<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state'
MICRO = 'file:<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db?mode=ro'
OUT = os.path.join(BASE, 'signal_overlay.json')


def load_trades():
    rows = []
    for f, track in (('forward_trades_gen3.json', 'GEN3'), ('forward_trades_zvol.json', 'ZVOL')):
        d = json.load(open(os.path.join(ST, f)))
        for t in d['closed']:
            if t.get('pnl_pct') is None or t.get('entry_ts_epoch') is None:
                continue
            rows.append(dict(id=t['id'], track=track, symbol=t['symbol'],
                             entry=t['entry_ts_epoch'], exit=t.get('exit_ts_epoch'),
                             pnl=t['pnl_pct'], cost=t.get('roundtrip_cost_pct') or 0.2,
                             reason=t.get('exit_reason'), label=t.get('ledger_label')))
    return pd.DataFrame(rows).sort_values(['track', 'entry'])


def load_micro():
    c = sqlite3.connect(MICRO, uri=True)
    m = pd.read_sql_query('select market, ts, spread_bp10, bid_depth5_krw, ask_depth5_krw,'
                          ' bar_top5_bp, buy_ratio_bp, net_buy_krw, log_spread from micro_5m'
                          if False else
                          'select market, ts, spread_bp10, bid_depth5_krw, ask_depth5_krw,'
                          ' bar_top5_bp, buy_ratio_bp, net_buy_krw, n_trades, tick_span_s'
                          ' from micro_5m', c)
    c.close()
    m['spread_bp'] = m['spread_bp10'] / 10.0
    m['buy_ratio'] = m['buy_ratio_bp'] / 1e4
    m['depth_imb'] = np.log(m['bid_depth5_krw'].clip(lower=1)) - np.log(m['ask_depth5_krw'].clip(lower=1))
    return m


def asof_join(tr, m):
    """각 거래의 진입 시각 이전(<= entry) 마지막 버킷. 300초 초과면 결측으로 둔다."""
    out = []
    for t in tr.itertuples():
        sub = m[(m.market == t.symbol) & (m.ts <= t.entry)]
        if len(sub) == 0:
            out.append(dict(id=t.id, has_micro=0))
            continue
        r = sub.iloc[-1]
        gap = t.entry - int(r.ts)
        out.append(dict(id=t.id, has_micro=int(gap <= 600), micro_gap_s=int(gap),
                        spread_bp=r.spread_bp, buy_ratio=r.buy_ratio, depth_imb=r.depth_imb,
                        log_bar5=(r.bar_top5_bp / 1e4) if pd.notna(r.bar_top5_bp) else np.nan,
                        n_trades=r.n_trades, tick_span_s=r.tick_span_s))
    return pd.DataFrame(out)


def boot(vals, reps=2000, seed=5):
    rng = np.random.default_rng(seed)
    n = len(vals)
    if n < 5:
        return [None, None]
    idx = rng.integers(0, n, size=(reps, n))
    means = vals[idx].mean(axis=1)
    return [round(float(np.percentile(means, 2.5)), 3), round(float(np.percentile(means, 97.5)), 3)]


def stat(sub, label):
    if not len(sub):
        return dict(group=label, n=0)
    # 원장 pnl_pct 는 이미 왕복비용(roundtrip_cost_pct) 차감 후 순손익이다
    #   실측: entry 89.8 → exit 89.0, pnl_pct −1.089 = 원시 −0.891 − 0.198.
    net = sub.pnl.values
    return dict(group=label, n=int(len(sub)), mean_net_pct=round(float(net.mean()), 3),
                ci95=boot(net), win_rate=round(float((net > 0).mean()), 3),
                median_net_pct=round(float(np.median(net)), 3))


def main():
    tr = load_trades()
    m = load_micro()
    j = asof_join(tr, m)
    df = tr.merge(j, on='id', how='left')
    df['has_micro'] = df['has_micro'].fillna(0).astype(int)
    out = {'trades': int(len(df)), 'micro_available': int(df.has_micro.sum()),
           'micro_window_s': 600, 'net_definition': 'pnl_pct (원장이 이미 왕복비용 차감 후 — entry 89.8→exit 89.0, pnl −1.089 = raw −0.891 − 0.198)',
           'groups': [], 'by_track': {}}
    for trk, sub in df.groupby('track'):
        g = {'all': stat(sub, 'all'),
             'micro': stat(sub[sub.has_micro == 1], 'micro_available'),
             'no_micro': stat(sub[sub.has_micro == 0], 'no_micro')}
        mm = sub[sub.has_micro == 1]
        if len(mm) >= 30:
            hi = mm.spread_bp > mm.spread_bp.median()
            g['spread_low'] = stat(mm[~hi], 'spread<=median')
            g['spread_high'] = stat(mm[hi], 'spread>median')
            g['buy_ratio_low'] = stat(mm[mm.buy_ratio <= 0.5], 'buy_ratio<=0.5')
            g['buy_ratio_high'] = stat(mm[mm.buy_ratio > 0.5], 'buy_ratio>0.5')
            g['depth_pos'] = stat(mm[mm.depth_imb > 0], 'bid_depth>ask_depth')
            g['depth_neg'] = stat(mm[mm.depth_imb <= 0], 'bid_depth<=ask_depth')
            g['filter_combo'] = stat(mm[(mm.spread_bp <= mm.spread_bp.median()) &
                                        (mm.buy_ratio <= 0.5)], 'spread<=med & buy<=0.5')
            g['remainder'] = stat(mm[~((mm.spread_bp <= mm.spread_bp.median()) &
                                       (mm.buy_ratio <= 0.5))], 'rest of micro')
            g['median_spread_bp'] = round(float(mm.spread_bp.median()), 2)
            g['median_buy_ratio'] = round(float(mm.buy_ratio.median()), 4)
        out['by_track'][trk] = g
    for trk, sub in df.groupby('track'):
        for k, v in out['by_track'][trk].items():
            if isinstance(v, dict):
                v = dict(v); v['track'] = trk
                out['groups'].append(v)
    json.dump(out, open(OUT, 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1)[:5000])


if __name__ == '__main__':
    main()
