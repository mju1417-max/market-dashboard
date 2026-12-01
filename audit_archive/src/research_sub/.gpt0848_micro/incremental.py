#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GPT 0848 audit item 1: 미시구조(호가·체결강도)의 추가 예측력 + 결측 선택편향.

입력: P107 look-ahead 차단 패널(research/.p107_micro/dataset.pkl) 그대로.
IS/OOS 경계도 P107 과 동일(IS < 2026-11-28 07:30 KST · 1시간 퍼지 · OOS >= 08:30).
계수·문턱은 IS 에서만 학습하고 OOS 는 손대지 않고 채점한다.
출력: research/.gpt0848_micro/incremental_result.json
"""
import json
import os
import pickle

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score

BASE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(BASE, '..', '.p107_micro', 'dataset.pkl')
OUT = os.path.join(BASE, 'incremental_result.json')
COST = 0.0053          # 테이커 왕복 실측비용 = P107 §5 (스프레드 43bp + 수수료 10bp)
K = 3

CANDLE = ['ret_5m', 'ret_15m', 'ret_30m', 'ret_60m', 'ret_180m', 'vol_30m', 'vol_5m',
          'turn_5m', 'log_turn_30m', 'log_turn_24h', 'nbar_30m', 'nbar_5m',
          'dist_hi24', 'pos_24h', 'rel_ret_15m', 'rel_ret_30m', 'vol_ratio_30_60',
          'turn_accel', 'mkt_ret_15m', 'mkt_ret_30m', 'mkt_breadth_up',
          'btc_ret_15m', 'btc_ret_30m', 'btc_ret_60m', 'mkt_vol_med', 'mkt_turn_med']
MICRO = ['log_spread', 'log_bar5', 'depth_imb', 'conc_diff', 'size5_imb', 'size1_imb',
         'buy_ratio', 'netbuy_norm', 'log_n_trades', 'log_bid_depth', 'log_ask_depth',
         'd_log_bar5', 'd_buy_ratio', 'd_depth_imb', 'd_netbuy_norm', 'd_log_spread',
         'z_log_bar5', 'z_buy_ratio', 'z_depth_imb', 'z_netbuy_norm',
         'cs_log_bar5', 'cs_buy_ratio', 'cs_depth_imb', 'cs_size5_imb',
         'cs_netbuy_norm', 'cs_log_spread', 'cs_log_bid_depth', 'cs_conc_diff',
         'breadth_bar5', 'breadth_buy', 'breadth_depth']
KEEP = ['market', 'ts', 'px', 'stale_s', 'fmax_1800', 'fmin_1800', 'fend_1800',
        'fmax_900', 'fend_900', 'turn_30m', 'spread_bp'] + CANDLE + MICRO


def load():
    d = pickle.load(open(SRC, 'rb'))
    d = d[~d['is_stable'].astype(bool)]
    d = d[[c for c in KEEP if c in d.columns]].copy()
    d['ts'] = d['ts'].astype('int64')
    d['has_tick'] = d['buy_ratio'].notna().astype(int)
    d['has_quote'] = d['log_bar5'].notna().astype(int)
    d['has_size5'] = d['size5_imb'].notna().astype(int)
    return d


def fit_predict(tr, te, feats):
    # 상수 열(값 1종)은 HGB binning 이 실패한다 — IS 에서만 판단해 제거한다.
    feats = [c for c in feats if c in tr.columns and tr[c].nunique(dropna=True) >= 2]
    m = HistGradientBoostingClassifier(max_iter=220, learning_rate=0.06,
                                       max_leaf_nodes=31, min_samples_leaf=40,
                                       l2_regularization=1.0, random_state=7)
    m.fit(tr[feats].astype('float32').values, tr['y'].values)
    return m.predict_proba(te[feats].astype('float32').values)[:, 1]


def _boot_idx(groups, rng):
    ug = np.unique(groups)
    pick = rng.choice(ug, size=len(ug), replace=True)
    return ug, pick


def auc_ci(y, s, groups, reps=300, seed=11):
    rng = np.random.default_rng(seed)
    base = float(roc_auc_score(y, s))
    ug = np.unique(groups)
    pos = {g: np.where(groups == g)[0] for g in ug}
    out = []
    for _ in range(reps):
        idx = np.concatenate([pos[g] for g in rng.choice(ug, size=len(ug), replace=True)])
        if len(np.unique(y[idx])) < 2:
            continue
        out.append(roc_auc_score(y[idx], s[idx]))
    return dict(auc=round(base, 4), ci=[round(float(np.percentile(out, 2.5)), 4),
                                       round(float(np.percentile(out, 97.5)), 4)], n=int(len(y)))


def paired_delta(y, s1, s2, groups, reps=300, seed=13):
    rng = np.random.default_rng(seed)
    ug = np.unique(groups)
    pos = {g: np.where(groups == g)[0] for g in ug}
    out = []
    for _ in range(reps):
        idx = np.concatenate([pos[g] for g in rng.choice(ug, size=len(ug), replace=True)])
        yy = y[idx]
        if len(np.unique(yy)) < 2:
            continue
        out.append(roc_auc_score(yy, s2[idx]) - roc_auc_score(yy, s1[idx]))
    return dict(delta=round(float(roc_auc_score(y, s2) - roc_auc_score(y, s1)), 4),
                ci=[round(float(np.percentile(out, 2.5)), 4),
                    round(float(np.percentile(out, 97.5)), 4)])


def topk(te, score, col='fend_1800', k=K):
    t = te.assign(_s=score)
    t = t[t['stale_s'].notna() & (t['stale_s'] <= 300) & t[col].notna()]
    if not len(t):
        return dict(n=0)
    t = t.sort_values(['ts', '_s'], ascending=[True, False])
    sel = t.groupby('ts').head(k)
    net = (sel[col].values - COST) * 100
    g = sel['ts'].values
    rng = np.random.default_rng(19)
    ug = np.unique(g)
    pos = {x: np.where(g == x)[0] for x in ug}
    means = []
    for _ in range(400):
        idx = np.concatenate([pos[x] for x in rng.choice(ug, size=len(ug), replace=True)])
        means.append(net[idx].mean())
    order = np.argsort(-net)
    top3 = float(net[order[:3]].sum())
    tot = float(net.sum())
    return dict(n=int(len(sel)), buckets=int(len(ug)), mean_net_pct=round(float(net.mean()), 4),
                ci95=[round(float(np.percentile(means, 2.5)), 4),
                      round(float(np.percentile(means, 97.5)), 4)],
                win_rate=round(float((net > 0).mean()), 4),
                sum_net_pct=round(tot, 3),
                top3_share_of_gross=round(top3 / tot, 3) if tot else None,
                _sel=sel[['ts', 'market', 'fend_1800']].assign(net=net))


def main():
    d = load()
    d['y'] = (d['fmax_1800'] >= 0.05).astype(int)
    d = d[d['px'].notna() & d['fmax_1800'].notna()].copy()
    IS_END, OOS_START = 1795806600, 1795810200
    isd = d[d['ts'] < IS_END]
    oos = d[d['ts'] >= OOS_START]
    out = {'source': 'research/.p107_micro/dataset.pkl', 'cost_roundtrip_pct': COST * 100,
           'label': 'fmax_1800 >= +5% (30분 내 최고 종가 기준)',
           'split': {'is': ['2026-11-27 20:47', '2026-11-28 07:30'],
                     'oos': ['2026-11-28 08:30', '2026-11-29 06:07'],
                     'is_rows': int(len(isd)), 'oos_rows': int(len(oos)),
                     'is_buckets': int(isd['ts'].nunique()), 'oos_buckets': int(oos['ts'].nunique()),
                     'is_event_rate': round(float(isd['y'].mean()), 4),
                     'oos_event_rate': round(float(oos['y'].mean()), 4)},
           'tick_coverage': {'rows': int(len(d)), 'has_tick': int(d['has_tick'].sum()),
                             'has_tick_pct': round(float(d['has_tick'].mean()) * 100, 2),
                             'buckets': int(d['ts'].nunique())},
           'auc': {}, 'topk': {}, 'missingness': {}, 'micro_edge_by_volume_rank': {}}

    # ---- A. 전체 행: 기준선 vs 기준선+미시구조 vs 미시구조만 -----------------
    sc = {}
    sc['base'] = fit_predict(isd, oos, CANDLE)
    sc['base+micro'] = fit_predict(isd, oos, CANDLE + MICRO)
    sc['base+micro+missing_flags'] = fit_predict(isd, oos, CANDLE + MICRO + ['has_tick'])
    sc['micro_only'] = fit_predict(isd, oos, MICRO)
    for k, v in sc.items():
        out['auc'][k] = auc_ci(oos['y'].values, v, oos['ts'].values)
    out['auc']['delta base → base+micro'] = paired_delta(
        oos['y'].values, sc['base'], sc['base+micro'], oos['ts'].values)
    out['auc']['delta base → base+micro+missing_flag'] = paired_delta(
        oos['y'].values, sc['base'], sc['base+micro+missing_flags'], oos['ts'].values)

    # ---- B. 체결강도 확보 행만(미시구조가 실제로 있는 표본) ----------------
    om = oos['has_tick'].values == 1
    im = isd['has_tick'].values == 1
    b = fit_predict(isd[im], oos[om], CANDLE)
    bm = fit_predict(isd[im], oos[om], CANDLE + MICRO)
    out['auc']['tick_subset'] = {
        'n_is': int(im.sum()), 'n_oos': int(om.sum()),
        'base': auc_ci(oos['y'].values[om], b, oos['ts'].values[om]),
        'base+micro': auc_ci(oos['y'].values[om], bm, oos['ts'].values[om]),
        'delta': paired_delta(oos['y'].values[om], b, bm, oos['ts'].values[om])}

    # ---- C. 결측 자체의 정보: has_tick 교차표 ------------------------------
    for grp, sub in (('has_tick', d[d['has_tick'] == 1]), ('no_tick', d[d['has_tick'] == 0])):
        out['missingness'][grp] = {
            'rows': int(len(sub)), 'markets': int(sub['market'].nunique()),
            'event5_rate': round(float((sub['fmax_1800'] >= 0.05).mean()), 4),
            'event3_rate': round(float((sub['fmax_1800'] >= 0.03).mean()), 4),
            'median_turn_30m_krw': float(np.nanmedian(sub['turn_30m'])),
            'median_spread_bp': round(float(np.nanmedian(sub['spread_bp'])), 2),
            'median_stale_s': float(np.nanmedian(sub['stale_s'])),
            'p99_event5': round(float(np.nanpercentile(sub['fmax_1800'], 99)), 3)}
        # 상위 거래대금 분위별 +5% 비율(선택편향의 방향)
    d['turn_q'] = d.groupby('ts')['turn_30m'].transform(
        lambda s: pd.qcut(s.rank(method='first'), 5, labels=False))
    for q, sub in d.groupby('turn_q'):
        out['micro_edge_by_volume_rank']['Q%d' % (int(q) + 1 if pd.notna(q) else -1)] = {
            'rows': int(len(sub)), 'has_tick_pct': round(float(sub['has_tick'].mean()) * 100, 1),
            'event5_rate': round(float((sub['fmax_1800'] >= 0.05).mean()), 4),
            'median_turn_30m_krw': float(np.nanmedian(sub['turn_30m']))}

    # ---- D. 비용 차감 손익: 기준선 vs 기준선+미시구조 (OOS, 매 버킷 상위 K) --
    for name, col in (('hold30m', 'fend_1800'), ('hold15m', 'fend_900')):
        for tag, s in (('base', sc['base']), ('base+micro', sc['base+micro'])):
            r = topk(oos, s, col=col)
            r.pop('_sel', None)
            out['topk']['%s/%s' % (tag, name)] = r
    # 결측군·확보군 각각의 동일 기준선 상위 K 손익
    for grp, mask in (('has_tick', om), ('no_tick', ~om)):
        sub = oos[mask]
        r = topk(sub, sc['base'][mask], col='fend_1800')
        r.pop('_sel', None)
        out['topk']['base/%s' % grp] = r

    os.makedirs(BASE, exist_ok=True)
    json.dump(out, open(OUT, 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ('split', 'tick_coverage', 'auc')},
                     ensure_ascii=False, indent=1)[:6000])
    print('TOP K', json.dumps(out['topk'], ensure_ascii=False, indent=1)[:2500])
    print('MISS', json.dumps(out['missingness'], ensure_ascii=False, indent=1)[:2000])


if __name__ == '__main__':
    main()
