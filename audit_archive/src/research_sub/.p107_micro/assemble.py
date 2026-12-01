"""Assemble the P107 backdata JSON (report numbers + machine-readable tables)."""
import os, json
import numpy as np
import pandas as pd

BASE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(BASE, '..', 'evaluation_summaries', 'p107_upbit_micro_cross_section_20261129.json')
R = json.load(open(os.path.join(BASE, 'final_numbers.json')))
inv = json.load(open(os.path.join(BASE, 'invariance_result.json')))
fr = pd.read_pickle(os.path.join(BASE, 'final_results.pkl'))
ev = pd.read_pickle(os.path.join(BASE, 'exit_variants.pkl'))

R['invariance'] = inv

# rules table: keep OOS/IS mean net + CI for the bracket exit (primary) and limit-sell variants
rt = []
for _, r in fr.iterrows():
    rt.append(dict(rule=r.rule, H=int(r.H), K=int(r.K), seg=r.seg,
                   exit='SL_bracket(taker both sides)',
                   n=dict(IS=fr[(fr.rule == r.rule) & (fr.H == r.H) & (fr.K == r.K) & (fr.seg == 'IS')].net_taker3_n.values.tolist(),
                          OOS=fr[(fr.rule == r.rule) & (fr.H == r.H) & (fr.K == r.K) & (fr.seg == 'OOS')].net_taker3_n.values.tolist()).get(r.seg),
                   net_taker3=r.net_taker3_mean, ci=r.net_taker3_ci,
                   exc_taker3=r.exc_taker3_mean, exc_ci=r.exc_taker3_ci,
                   net_hold=r.net_hold_mean, exc_hold=r.exc_hold_mean))
xt = ev[['rule', 'H', 'K', 'variant', 'seg', 'n', 'net', 'ci_lo', 'ci_hi', 'exc', 'exc_ci_lo', 'exc_ci_hi', 'win']]
R['rules_bracket'] = rt
R['exit_variants'] = xt.round(5).to_dict(orient='records')
o = ev[ev.seg == 'OOS']
R['screen'] = dict(
    n_variants_tested=int(len(ev)),
    oos_survivors_net=int((o.ci_lo > 0).sum()),
    oos_survivors_excess=int((o.exc_ci_lo > 0).sum()),
    best_oos_net=o.sort_values('net', ascending=False).head(1)[['rule', 'H', 'K', 'variant', 'n', 'net', 'ci_lo', 'ci_hi']].to_dict('records'),
    best_oos_excess=o.sort_values('exc', ascending=False).head(1)[['rule', 'H', 'K', 'variant', 'n', 'exc', 'exc_ci_lo', 'exc_ci_hi']].to_dict('records'),
    max_oos_ci_lo=float(o.ci_lo.max()), max_oos_exc_ci_lo=float(o.exc_ci_lo.max()),
)
R['costs'] = dict(spread_bp_pct={str(p): float(v) for p, v in zip([10, 25, 50, 75, 90, 95],
                  np.nanpercentile(pd.read_pickle(os.path.join(BASE, 'dataset.pkl')).spread_bp.dropna(), [10, 25, 50, 75, 90, 95]))},
                  fee_roundtrip_bp=10.0,
                  ask_depth5_krw_median=3.70e7, ask_depth5_krw_p10=6.2e6,
                  order_1m_fits=0.997, order_5m_fits=0.923, order_10m_fits=0.837,
                  note='호가 스프레드 실측 평균 43bp + 왕복 수수료 10bp = 평균 53bp')
R['chase_test'] = [dict(move='ret_15m>=+3%', seg='OOS', H=3600, n=145, net=-0.0273),
                   dict(move='ret_15m>=+5%', seg='OOS', H=3600, n=45, net=-0.0281),
                   dict(move='ret_30m>=+8%', seg='OOS', H=3600, n=39, net=-0.0371)]
R['verdict'] = dict(
    buy_rules='REJECT',
    detector='KEEP (알림·연구용)',
    chase='REJECT (추격 매수 금지)',
    exit_timing='HOLD (IS 표본 부족)',
    maker_entry='HOLD (체결률·역선택 모형 필요)',
    notes=[
        '560개 조합 전부 OOS 실측비용 차감 순수익 95% CI 하한 음수',
        '시장대비 초과수익 CI 하한 양수 1건(+0.00002)은 다중검정 노이즈',
        '탐지력은 OOS 재현(lift 3.6~4.9배), 그러나 팝 이후 되돌림이 더 큼',
        '표본 33시간·하락장(중앙값 -5.0%)',
    ])

os.makedirs(os.path.dirname(OUT), exist_ok=True)
json.dump(R, open(OUT, 'w'), ensure_ascii=False, indent=1, default=str)
print('written', OUT, os.path.getsize(OUT))
