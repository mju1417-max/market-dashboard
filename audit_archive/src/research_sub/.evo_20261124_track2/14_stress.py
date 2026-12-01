"""#8 유망 후보 전부에 대한 동시 스트레스 — Top-1/3/5 제외 + 비용 2배 + 슬리피지 +20bp.

각 후보의 거래 단위 손익 배열을 만들고
  · 95% CI(거래일 클러스터)
  · Top-1/3/5 제외 평균
  · 동시 스트레스(비용 2배 + 20bp = 건당 −0.4%p) 평균
을 한 번에 계산한다. 통과 기준: ① CI 하한 > 0 ② 스트레스 평균 > 0 ③ Top-1 제외 평균 > 0.
"""
import sys, json, numpy as np
sys.path.insert(0, '<WORKSPACE>/research/.evo_20261124_track2')
from lib import *
from importlib.machinery import SourceFileLoader
ex = SourceFileLoader('ex3', '<WORKSPACE>/research/.evo_20261124_track2/10_exit_ab.py').load_module()
sl = SourceFileLoader('sl3', '<WORKSPACE>/research/.evo_20261124_track2/12_slots.py').load_module()

GATE_H = {9, 10, 11, 12}


def build():
    d = load_gen3()
    closed = [t for t in d['closed'] if t.get('pnl_pct') is not None and t.get('entry_ts_epoch')]
    raws = []
    for t in closed:
        bars = up_sym_bars(t['symbol'])
        t0 = int(t['entry_ts_epoch']); entry = float(t['entry_price'])
        ts, o, h, l, c = ex.build_path(bars, t0)
        if not ts:
            continue
        r120 = ex.run_rule(dict(kind='TIME', hz=120, sl=False), entry, ts, o, h, l, c)
        r180 = ex.run_rule(dict(kind='TIME', hz=180, sl=False), entry, ts, o, h, l, c)
        raws.append(dict(id=t['id'], day=kst_day(t0), hour=kst_hour(t0), ts=t0, exit_ts=int(t['exit_ts_epoch']),
                         symbol=t['symbol'], v120=round(pnl_pct(entry, r120[1]), 4),
                         v180=round(pnl_pct(entry, r180[1]), 4), ledger=t['pnl_pct'], mfe=t.get('mfe_pct'),
                         turn=(t.get('liquidity_turnover_60m') or 0)))
    dl = {r['id']: r for r in json.load(open(f'{DIR}/out/delay_rows.json'))}
    for r in raws:
        r['v0'] = dl[r['id']]['d0']['pnl120'] if dl.get(r['id'], {}).get('d0') else None
    return raws


def arr(rows, key):
    return [dict(v=r[key], day=r['day']) for r in rows if r.get(key) is not None]


def cand(rows, key, label):
    a = arr(rows, key)
    p = [x['v'] for x in a]
    if not p:
        return dict(label=label, n=0)
    return dict(label=label, n=len(p), mean=round(float(np.mean(p)), 4), sum=round(float(np.sum(p)), 2),
                ci95_day=ci95_day_cluster(a), topk={k: v['mean'] for k, v in topk_excluded(p).items()},
                stress_mean=round(sum(stress_pnl(x) for x in p) / len(p), 4),
                stress_sum=round(sum(stress_pnl(x) for x in p), 2),
                stress_top1=round(float(np.mean(sorted([stress_pnl(x) for x in p], reverse=True)[1:])), 4) if len(p) > 1 else None,
                fold_pos=sum(1 for f, lo, hi in (('F1', '2026-11-18', '2026-11-20'), ('F2', '2026-11-20', '2026-11-21'),
                                                 ('F3', '2026-11-21', '2026-11-23'), ('F4', '2026-11-23', '2026-11-24'))
                             if (lambda s: bool(s) and np.mean(s) > 0)([x['v'] for x in a if lo <= x['day'] < hi])))


def main():
    raws = build()
    jdump(raws, 'stress_raw.json')
    # 슬롯 점유는 명목 보유기간(120분=+7200초, 180분=+10800초)으로 계산
    ev = [dict(ts=r['ts'], exit_ts=r['ts'] + 7200, pnl=r['v120'], score=r['turn'], sym=r['symbol'], id=r['id'],
               day=r['day'], mfe=r['mfe'], hour=r['hour']) for r in raws]
    ev180 = [dict(e, exit_ts=e['ts'] + 10800, pnl=dict(r, **{})['v180'] if False else e['v180']) for e in [dict(x, v180=y['v180']) for x, y in zip(ev, raws)]]
    taken3 = sl.simulate(ev, 3)[0]
    taken5 = sl.simulate(ev, 5)[0]
    ids3 = set(x['id'] for x in taken3)
    ids5 = set(x['id'] for x in taken5)
    gated = [r for r in raws if r['hour'] not in GATE_H]
    ev_g = [dict(e) for e in ev if e['hour'] not in GATE_H]
    tg3 = set(x['id'] for x in sl.simulate(ev_g, 3)[0])
    ev_g180 = [e for e in ev180 if e['hour'] not in GATE_H]
    tg3_180 = set(x['id'] for x in sl.simulate(ev_g180, 3)[0])
    out = {'candidates': {}}
    C = out['candidates']
    C['C0_기준선_GEN3_TIME120'] = cand(raws, 'v120', 'C0 기준선(전체·120분)')
    C['C1_진입0초'] = cand(raws, 'v0', 'C1 진입지연 0초(반사실)')
    C['C2_청산180분'] = cand(raws, 'v180', 'C2 청산 180분')
    C['C3_시간게이트09-12제외'] = cand(gated, 'v120', 'C3 시간게이트 09~12 제외')
    C['C4_게이트+180분'] = cand(gated, 'v180', 'C4 게이트+180분')
    C['C5_게이트+0초'] = cand(gated, 'v0', 'C5 게이트+진입0초')
    C['C6_3슬롯FIFO'] = cand([r for r in raws if r['id'] in ids3], 'v120', 'C6 3슬롯 FIFO')
    C['C7_5슬롯FIFO'] = cand([r for r in raws if r['id'] in ids5], 'v120', 'C7 5슬롯 FIFO')
    C['C8_3슬롯+게이트'] = cand([r for r in raws if r['id'] in tg3], 'v120', 'C8 3슬롯+시간게이트')
    C['C9_3슬롯+게이트+180분'] = cand([r for r in raws if r['id'] in tg3_180], 'v180', 'C9 3슬롯+게이트+180분')
    # 통과 판정
    for k, v in C.items():
        if not v.get('n'):
            continue
        v['pass_ci'] = bool(v['ci95_day'] and v['ci95_day'][0] > 0)
        v['pass_stress'] = v['stress_mean'] > 0
        v['pass_top1'] = (v['topk'].get('top1') or -9) > 0
        v['pass_top3'] = (v['topk'].get('top3') or -9) > 0
        v['pass_all3'] = v['pass_ci'] and v['pass_stress'] and v['pass_top1']
        v['pass_all4'] = v['pass_all3'] and v['pass_top3']
    out['rule'] = dict(ci='거래일 클러스터 95% CI 하한 > 0', stress='건당 −0.4%p 차감 후 평균 > 0',
                       top='Top-K 제외 평균 > 0', all3='CI·스트레스·Top1 동시 통과')
    jdump(out, 'stress.json')
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == '__main__':
    main()
