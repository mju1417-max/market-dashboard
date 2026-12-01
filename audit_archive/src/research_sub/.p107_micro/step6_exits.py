"""P107 step6: exit-rule variants (limit sell into the pop), fresh<=120 robustness, and
the overall survivor screen (max CI lower bound)."""
import os, json
import numpy as np
import pandas as pd
import step5_final as S

BASE = os.path.dirname(os.path.abspath(__file__))
FEE = S.FEE_BP


def run_exit_variants(d, rules):
    idx = d.set_index(['ts', 'market'])
    rows = []
    for name, (cond, score) in rules.items():
        for H, tp, sl in [(1800, 3, 1), (3600, 3, 1), (3600, 5, 2), (7200, 5, 2)]:
            for K in [1, 3]:
                pk = S.select_trades(d, cond, score, H, tp, sl, K)
                if len(pk) == 0:
                    continue
                tr = idx.loc[list(map(tuple, pk.values))].reset_index()
                tr['seg'] = np.where(tr.ts < S.SPLIT - S.PURGE, 'IS', np.where(tr.ts >= S.SPLIT, 'OOS', 'purge'))
                tr['hour'] = tr.ts // 3600
                sp = tr.spread_bp.fillna(d.spread_bp.median())
                tr['c_taker'] = (sp + FEE) / 1e4
                tr['c_half'] = sp / 2 / 1e4 + FEE / 1e4
                tr['mkt'] = tr[f'mkt_fend_{H}']
                variants = {}
                # (a) taker in/out with SL bracket
                variants[f'sl_{tp}_{sl}'] = (tr[f'rule_{H}_{tp}_{sl}'], tr.c_taker)
                # (b) taker buy(half spread) + resting limit sell at TP, no stop
                for TPl in (0.015, 0.02, 0.03):
                    r = np.where(tr[f'fmax_{H}'] >= TPl, TPl, tr[f'fend_{H}'])
                    variants[f'limit_{TPl}'] = (r, tr.c_half)
                # (c) hold to H
                variants['hold'] = (tr[f'fend_{H}'], tr.c_taker)
                for vname, (ret, cost) in variants.items():
                    net = ret - cost
                    exc = ret - tr.mkt - cost
                    for seg in ['IS', 'OOS']:
                        t = tr[tr.seg == seg]
                        if len(t) < 10:
                            continue
                        nn = net[tr.seg == seg].values
                        ee = exc[tr.seg == seg].values
                        ci = S.boot_ci(nn, t.hour.values)[0]
                        ci2 = S.boot_ci(ee, t.hour.values)[0]
                        rows.append(dict(rule=name, H=H, K=K, variant=vname, seg=seg, n=int(len(t)),
                                         net=float(np.nanmean(nn)), ci_lo=ci[0], ci_hi=ci[1],
                                         exc=float(np.nanmean(ee)), exc_ci_lo=ci2[0], exc_ci_hi=ci2[1],
                                         win=float(np.nanmean(nn > 0))))
    return pd.DataFrame(rows)


def main():
    d = S.load()
    isd = d[d.seg == 'IS']
    rules, E = S.factory(isd)
    r = run_exit_variants(d, rules)
    r.to_pickle(os.path.join(BASE, 'exit_variants.pkl'))
    o = r[r.seg == 'OOS']
    print('--- OOS top 12 by net')
    print(o.sort_values('net', ascending=False).head(12).round(4).to_string(index=False))
    print('\n--- OOS top 8 by market-relative excess')
    print(o.sort_values('exc', ascending=False).head(8).round(4).to_string(index=False))
    print('\nmax OOS ci_lo (net):', round(float(o.ci_lo.max()), 5),
          '| max OOS exc_ci_lo:', round(float(o.exc_ci_lo.max()), 5))
    print('survivors (OOS net ci_lo>0):', int((o.ci_lo > 0).sum()), '| (OOS exc ci_lo>0):', int((o.exc_ci_lo > 0).sum()))

    # fresh<=120 robustness for the three best-known rules
    rows = []
    for name in ['A_activity_tight', 'F_tight_vol', 'D_bidwall']:
        cond, score = rules[name]
        for H, tp, sl in [(3600, 5, 2)]:
            for fresh in [120, 300]:
                pk = S.select_trades(d, cond, score, H, tp, sl, 1, fresh=fresh)
                tr = d.set_index(['ts', 'market']).loc[list(map(tuple, pk.values))].reset_index()
                tr['seg'] = np.where(tr.ts < S.SPLIT - S.PURGE, 'IS', np.where(tr.ts >= S.SPLIT, 'OOS', 'purge'))
                net = tr[f'rule_{H}_{tp}_{sl}'] - (tr.spread_bp.fillna(50) + FEE) / 1e4
                for seg in ['IS', 'OOS']:
                    t = (tr.seg == seg).values
                    if t.sum() < 10:
                        continue
                    rows.append(dict(rule=name, fresh=fresh, seg=seg, n=int(t.sum()),
                                     net=float(net[t].mean()), cost_bp=float((tr.spread_bp.fillna(50) + FEE)[t].mean())))
    print('\n--- freshness robustness')
    print(pd.DataFrame(rows).round(4).to_string(index=False))


if __name__ == '__main__':
    main()
