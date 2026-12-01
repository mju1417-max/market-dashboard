"""P107 invariance test (look-ahead leak detector).

For each cutoff we perturb every micro snapshot and 1m bar that becomes available AFTER the
cutoff, in two ways, and require the judge-time features to be bit-identical:
  V: values randomized in place (timestamps untouched)
  T: timestamps shifted +60s AND values randomized  ("미래 봉/스냅샷을 1분 뒤로 변경")
Labels are expected to change (they are future outcomes) - that proves the perturbation is live.
"""
import os, json
import numpy as np
import pandas as pd
import common as C
from labels import labels_multi

BASE = os.path.dirname(os.path.abspath(__file__))


def build(micro, bars, judges):
    m = C.micro_features(micro)
    m = m[m.ts.isin(judges)].reset_index(drop=True)
    m['judge'] = m.ts + 60
    keys = m[['market', 'judge']].copy()
    cf = C.candle_features(keys, bars)
    return m.reset_index(drop=True), cf.reset_index(drop=True)


def perturb(micro, bars, cut, shift, seed=7):
    rng = np.random.default_rng(seed)
    m = micro.copy()
    fut = (m['avail'] > cut).values
    if shift:
        m.loc[fut, 'ts'] = m.loc[fut, 'ts'] + 60
        m.loc[fut, 'avail'] = m.loc[fut, 'avail'] + 60
    for c in ['bar_top5_bp', 'bar_all_bp', 'spread_bp10', 'bid_depth5_krw', 'bid_conc5_bp',
              'ask_depth5_krw', 'ask_conc5_bp', 'bid_size5', 'ask_size5', 'bid_size1', 'ask_size1',
              'buy_ratio_bp', 'net_buy_krw', 'n_trades', 'tick_span_s']:
        v = m[c].values.astype(float)
        noise = rng.uniform(0.5, 50.0, size=len(m)) * (np.abs(v) * 0.5 + 1.0)
        v[fut] = v[fut] + noise[fut]
        m[c] = v
    b = bars.copy()
    bf = (b['avail'] > cut).values
    if shift:
        b.loc[bf, 'bar_ts'] = b.loc[bf, 'bar_ts'] + 60
        b.loc[bf, 'bar_end'] = b.loc[bf, 'bar_end'] + 60
        b.loc[bf, 'avail'] = b.loc[bf, 'avail'] + 60
    for c in ['close', 'high', 'low', 'volume', 'turnover']:
        v = b[c].values.astype(float)
        v[bf] = v[bf] * rng.uniform(0.3, 3.0, size=bf.sum())
        b[c] = v
    return (m.sort_values(['market', 'ts']).reset_index(drop=True),
            b.sort_values(['market', 'bar_ts']).reset_index(drop=True))


def compare(df_a, df_b, cols, label):
    bad = []
    for c in cols:
        a, b = df_a[c].values, df_b[c].values
        eq = (a == b) | (pd.isna(a) & pd.isna(b))
        if not eq.all():
            bad.append((c, int((~eq).sum())))
    ok = not bad
    print(f'  {label}: {"PASS" if ok else "FAIL"}  {bad[:6]}')
    return ok, bad


def run(cut_labels):
    micro = C.load_micro(); bars = C.load_bars()
    ts_all = np.sort(micro.ts.unique())
    out = []
    for cut_iso, shift in cut_labels:
        cut = int(pd.Timestamp(cut_iso, tz='Asia/Seoul').timestamp())
        judges = ts_all[ts_all < cut]
        ma, ca = build(micro, bars, judges)
        mp, bp = perturb(micro, bars, cut, shift)
        mb, cb = build(mp, bp, judges)
        mode = 'T(shift+random)' if shift else 'V(random only)'
        print(f'cutoff {cut_iso} {mode} judges={len(judges)}')
        ok1, b1 = compare(ma, mb, [c for c in ma.columns], 'micro features')
        ok2, b2 = compare(ca, cb, list(ca.columns), 'candle features')
        la = labels_multi(ma.assign(px=ca.px.values)[['market', 'judge', 'px']], bars)
        lb = labels_multi(mb.assign(px=cb.px.values)[['market', 'judge', 'px']], bp)
        diff = int((~np.isclose(la['fmax_1800'].fillna(-1), lb['fmax_1800'].fillna(-1))).sum())
        print(f'  labels changed rows (must be >0): {diff}')
        out.append(dict(cutoff=cut_iso, mode=mode, n_judges=len(judges), pass_micro=ok1,
                        pass_candle=ok2, bad_micro=b1, bad_candle=b2, labels_changed=diff))
    return out


if __name__ == '__main__':
    res = run([('2026-11-28 12:00:00', False), ('2026-11-28 12:00:00', True),
               ('2026-11-29 04:40:00', True)])
    json.dump(res, open(os.path.join(BASE, 'invariance_result.json'), 'w'), ensure_ascii=False, indent=1)
    allpass = all(r['pass_micro'] and r['pass_candle'] and r['labels_changed'] > 0 for r in res)
    print('\nOVERALL', 'PASS' if allpass else 'FAIL')
