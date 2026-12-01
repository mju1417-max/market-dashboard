"""#4 진입 지연 구간별 순손익 — GEN3 570건.

정의
- '0초' = 신호봉 종가(=신호봉 마감 시각)에 체결했다고 가정한 반사실(counterfactual).
- 'd초' = 신호봉 마감 + d초가 되는 분봉 종가에 체결. 봉이 없으면 300초 내 다음 봉, 없으면 미체결.
- 실제 = 원장의 entry_ts/entry_price(수신·계산·주문 지연 반영).
- 청산은 두 정책 모두: P1 = 120분 시간만기(현행), P2 = 180분 시간만기(#3 최선).
"""
import sys, json, numpy as np
sys.path.insert(0, '<WORKSPACE>/research/.evo_20261124_track2')
from lib import *

DELAYS = [0, 30, 60, 120, 180, 240, 300, 480, 675, 900]


def price_at(bars, target, tol=300):
    start = ((target + 59) // 60) * 60   # 60초 격자로 올림
    for m in range(start, start + tol + 1, 60):
        b = bars.get(m)
        if b is not None:
            return m, b[3]
    return None, None


def exit_time(bars, t0, hz):
    """(t0, t0+hz*60] 마지막 종가 carry-forward"""
    end = t0 + hz * 60
    last = None
    for m in range(t0 + 60, end + 1, 60):
        b = bars.get(m)
        if b is not None:
            last = (m, b[3])
    if last is None:
        ks = [k for k in bars if k <= t0]
        if ks:
            last = (t0, bars[max(ks)][3])
    return last


def main():
    d = load_gen3()
    closed = [t for t in d['closed'] if t.get('pnl_pct') is not None and t.get('entry_ts_epoch') and t.get('signal_bar_epoch')]
    rows = []
    for t in closed:
        bars = up_sym_bars(t['symbol'])
        sb = int(t['signal_bar_epoch']); t0 = int(t['entry_ts_epoch'])
        entry_act = float(t['entry_price'])
        rec = dict(id=t['id'], day=kst_day(t0), sym=t['symbol'], sb=sb, sig_close=float(t['signal_bar_close']),
                   entry_act=entry_act, entry_sig_lag=int(t0 - (sb + 60)),
                   recv_lag=t.get('recv_lag_sec'), pnl_actual=t['pnl_pct'], nmin_hint=len(bars_between(bars, t0, t0 + 7200)))
        # 실제 진입 재현(동일 120분 청산)
        e = exit_time(bars, t0, 120)
        rec['pnl_act_replay120'] = round(pnl_pct(entry_act, e[1]), 4) if e else None
        e180 = exit_time(bars, t0, 180)
        rec['pnl_act_replay180'] = round(pnl_pct(entry_act, e180[1]), 4) if e180 else None
        for dl in DELAYS:
            ent_ts, px = price_at(bars, sb + 60 + dl)
            if ent_ts is None:
                rec[f'd{dl}'] = None
                continue
            ex = exit_time(bars, ent_ts, 120)
            ex2 = exit_time(bars, ent_ts, 180)
            rec[f'd{dl}'] = dict(ts=ent_ts, px=px, late_sec=ent_ts - (sb + 60),
                                 pnl120=round(pnl_pct(px, ex[1]), 4) if ex else None,
                                 pnl180=round(pnl_pct(px, ex2[1]), 4) if ex2 else None,
                                 drift_vs_sig=round((px / rec['sig_close'] - 1) * 100, 3),
                                 drift_vs_act=round((px / entry_act - 1) * 100, 3))
        rows.append(rec)
    out = {'n': len(rows), 'delay_curve': {}, 'buckets': {}, 'cost_note': '왕복 0.20% 동일'}
    for dl in DELAYS:
        ok = [r for r in rows if r.get(f'd{dl}') and r[f'd{dl}']['pnl120'] is not None]
        if not ok:
            out['delay_curve'][f'{dl}s'] = dict(fill_n=0, fill_rate=0.0)
            continue
        p120 = [r[f'd{dl}']['pnl120'] for r in ok]
        p180 = [r[f'd{dl}']['pnl180'] for r in ok]
        items120 = [dict(v=r[f'd{dl}']['pnl120'], day=r['day']) for r in ok]
        items180 = [dict(v=r[f'd{dl}']['pnl180'], day=r['day']) for r in ok]
        out['delay_curve'][f'{dl}s'] = dict(
            fill_n=len(ok), fill_rate=round(100 * len(ok) / len(rows), 1),
            mean120=round(float(np.mean(p120)), 4), sum120=round(float(np.sum(p120)), 2),
            ci95_day120=ci95_day_cluster(items120),
            mean180=round(float(np.mean(p180)), 4), ci95_day180=ci95_day_cluster(items180),
            mean_drift_vs_act=round(float(np.mean([r[f'd{dl}']['drift_vs_act'] for r in ok])), 3),
            win_pct120=round(100 * sum(1 for x in p120 if x > 0) / len(p120), 1),
            top1_120=round(float(np.mean(sorted(p120, reverse=True)[1:])), 4),
            stress120=round(sum(stress_pnl(x) for x in p120) / len(p120), 4))
    # 실제 지연 구간 버킷 (수신 지연 = 원장 entry 지연)
    def bucket(lag):
        if lag <= 120: return 'a.<=120s'
        if lag <= 300: return 'b.121-300s'
        if lag <= 480: return 'c.301-480s'
        if lag <= 675: return 'd.481-675s'
        return 'e.>675s'
    bk = {}
    for r in rows:
        if r['entry_sig_lag'] is None: continue
        k = bucket(r['entry_sig_lag'])
        bk.setdefault(k, []).append(r)
    for k, rs in sorted(bk.items()):
        act = [r['pnl_act_replay120'] for r in rs if r['pnl_act_replay120'] is not None]
        z = [r['d0']['pnl120'] for r in rs if r.get('d0')]
        out['buckets'][k] = dict(n=len(rs),
                                 lag_med=round(float(np.median([r['entry_sig_lag'] for r in rs])), 0),
                                 actual_mean=round(float(np.mean(act)), 4),
                                 d0_mean=round(float(np.mean(z)), 4) if z else None,
                                 gap_d0_minus_act=round(float(np.mean(z) - np.mean(act)), 4) if z else None,
                                 ci95_act=ci95_day_cluster([dict(v=r['pnl_act_replay120'], day=r['day']) for r in rs if r['pnl_act_replay120'] is not None]))
    # 전체: 0초 vs 실제
    d0 = [r['d0']['pnl120'] for r in rows if r.get('d0')]
    act = [r['pnl_act_replay120'] for r in rows if r['pnl_act_replay120'] is not None]
    pairs = [(r['d0']['pnl120'], r['pnl_act_replay120']) for r in rows if r.get('d0') and r['pnl_act_replay120'] is not None]
    out['overall'] = dict(n0=len(d0), d0_mean=round(float(np.mean(d0)), 4), act_mean=round(float(np.mean(act)), 4),
                          gap=round(float(np.mean([a - b for a, b in pairs])), 4),
                          gap_ci95_day=ci95_day_cluster([dict(v=a - b, day=r['day']) for r in rows if r.get('d0') and r['pnl_act_replay120'] is not None for a, b in [(r['d0']['pnl120'], r['pnl_act_replay120'])]]),
                          d0_ci95_day=ci95_day_cluster([dict(v=r['d0']['pnl120'], day=r['day']) for r in rows if r.get('d0')]),
                          act_ci95_day=ci95_day_cluster([dict(v=r['pnl_act_replay120'], day=r['day']) for r in rows if r['pnl_act_replay120'] is not None]),
                          d0_stress=round(sum(stress_pnl(x) for x in d0) / len(d0), 4),
                          act_topk=topk_excluded(act), d0_topk=topk_excluded(d0))
    # 잔여 지연 = 실제 진입 지연 - 수신 지연
    res = [r['entry_sig_lag'] - (r['recv_lag'] or 0) for r in rows if r['recv_lag'] is not None]
    out['delay_decomp'] = dict(n=len(res), med_total=round(float(np.median([r['entry_sig_lag'] for r in rows])), 1),
                               med_recv=round(float(np.median([r['recv_lag'] for r in rows if r['recv_lag'] is not None])), 1),
                               med_residual=round(float(np.median(res)), 1),
                               p90_total=round(float(np.percentile([r['entry_sig_lag'] for r in rows], 90)), 1),
                               p90_recv=round(float(np.percentile([r['recv_lag'] for r in rows if r['recv_lag'] is not None], 90)), 1))
    jdump(out, 'delay.json')
    jdump(rows[:600], 'delay_rows.json')
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == '__main__':
    main()
