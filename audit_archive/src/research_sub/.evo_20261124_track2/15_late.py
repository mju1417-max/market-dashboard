"""#9 LATE_RECOVERY '제때 실행됐다면' vs 지연 실행 vs 정책(미진입).

원천: P78 Shadow signals(status='LATE_RECOVERY'). 2026-11-24 04:26 스냅샷 245건(UP 151·US 94).
두 가지 평가 모드를 함께 낸다(둘 다 같은 방향이면 결론이 데이터 시점에 좌우되지 않는다).
  A) snapshot: 봉을 스냅샷 시각(04:26 KST)까지만 사용. 진입+120분이 스냅샷을 넘는 건은 '미완결'로 평균 제외.
  B) full: 실행 시점(05:0x KST)까지 수집된 봉 전체. 만기까지 경로가 있는 245건 전부.
 - 정책 현행: 지연 복구 신호는 발송만 하고 진입 제외(actionable=0) → 손익 0.
 - '제때' 반사실: 신호봉 확정+60초 체결.  '지연' 반대사실: 실제 수신·계산 후+60초 체결.
 - 청산: P78 정책(TP +2% / SL -1.5% / 120분), 무거래 분 carry-forward, 동시 접촉 시 SL 우선.
"""
import sys, json, sqlite3
import numpy as np
sys.path.insert(0, '<WORKSPACE>/research/.evo_20261124_track2')
from lib import *
from importlib.machinery import SourceFileLoader
ex = SourceFileLoader('ex4', '<WORKSPACE>/research/.evo_20261124_track2/10_exit_ab.py').load_module()

UP_DB = '<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db'
US_DB = '<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db'


def load_bars(market, symbol, cutoff=None):
    db = UP_DB if market == 'UP' else US_DB
    key = 'market' if market == 'UP' else 'symbol'
    con = sqlite3.connect('file:' + db + '?mode=ro', uri=True)
    con.execute('PRAGMA query_only=ON')
    tscol = "strftime('%s', ts_utc)" if market == 'UP' else 'ts_utc'
    rows = con.execute(f'select {tscol}, open, high, low, close from candles_1m where {key}=? order by ts_utc',
                       (symbol,)).fetchall()
    con.close()
    d = {int(r[0]): (r[1], r[2], r[3], r[4]) for r in rows if cutoff is None or int(r[0]) <= cutoff}
    return d


def first_bar(bars, target, tol=900):
    start = ((target + 59) // 60) * 60
    for k in range(start, start + tol + 1, 60):
        b = bars.get(k)
        if b is not None:
            return k, b[3]
    return None, None


def trade_pnl(bars, ent_ts, px):
    ts, o, h, l, c = ex.build_path(bars, ent_ts)
    r = ex.run_rule(dict(kind='TPSL', tp=2.0, sl=True), px, ts, o, h, l, c)
    if r is None:
        return None
    return round(pnl_pct(px, r[1]), 4), r[2]


def evaluate(mode, sigs):
    cutoff = SNAP_EPOCH if mode == 'snapshot' else None
    rows = []
    for s in sigs:
        bars = load_bars(s['market'], s['symbol'], cutoff)
        confirm = s['bar_confirm_ts'] or (s['bar_start_ts'] + 60)
        act_ts = s['first_received_ts'] or s['decision_ts']
        t_ts, t_px = first_bar(bars, confirm + 60)
        l_ts, l_px = first_bar(bars, (act_ts or confirm) + 60)
        rec = dict(id=s['sig_id'], market=s['market'], symbol=s['symbol'], gate=s['gate'],
                   late_sec=s['late_sec'], score=s['score'], confirm=confirm, act_ts=act_ts,
                   day=kst_day(confirm), timely=None, late=None, censored=False)
        if mode == 'snapshot' and ((t_ts and t_ts + 7200 > SNAP_EPOCH) or (l_ts and l_ts + 7200 > SNAP_EPOCH)):
            rec['censored'] = True
            rows.append(rec); continue
        if t_px is not None:
            tr = trade_pnl(bars, t_ts, t_px)
            if tr:
                rec['timely'] = dict(ts=t_ts, px=t_px, pnl=tr[0], reason=tr[1],
                                     drift_pct=round((t_px / (s['signal_close'] or t_px) - 1) * 100, 3))
        if l_px is not None:
            tr = trade_pnl(bars, l_ts, l_px)
            if tr:
                rec['late'] = dict(ts=l_ts, px=l_px, pnl=tr[0], reason=tr[1],
                                   drift_vs_timely_pct=round((l_px / t_px - 1) * 100, 3) if t_px else None)
        rows.append(rec)
    return rows


def summarize(rows, mode):
    n_cen = sum(1 for r in rows if r.get('censored'))
    out = {'mode': mode, 'n_late': len(rows), 'n_censored': n_cen, 'by_market': {}}
    for mk in ('UP', 'US'):
        rs = [r for r in rows if r['market'] == mk]
        tv = [r['timely']['pnl'] for r in rs if r['timely']]
        lv = [r['late']['pnl'] for r in rs if r['late']]
        pair = [(r['timely']['pnl'], r['late']['pnl']) for r in rs if r['timely'] and r['late']]
        out['by_market'][mk] = dict(
            n=len(rs), evaluable_timely=len(tv), evaluable_late=len(lv), paired=len(pair),
            timely_mean=round(float(np.mean(tv)), 4) if tv else None,
            timely_sum=round(float(np.sum(tv)), 2) if tv else None,
            timely_win=round(100 * sum(1 for x in tv if x > 0) / len(tv), 1) if tv else None,
            timely_ci=ci95_day_cluster([dict(v=r['timely']['pnl'], day=r['day']) for r in rs if r['timely']]),
            timely_topk=topk_excluded(tv) if tv else None,
            late_mean=round(float(np.mean(lv)), 4) if lv else None,
            late_sum=round(float(np.sum(lv)), 2) if lv else None,
            delta_mean=round(float(np.mean([a - b for a, b in pair])), 4) if pair else None,
            gate_breakdown={g: dict(n=sum(1 for r in rs if r['gate'] == g),
                                    timely_mean=round(float(np.mean([r['timely']['pnl'] for r in rs if r['gate'] == g and r['timely']])), 4)
                                    if any(r['gate'] == g and r['timely'] for r in rs) else None)
                            for g in sorted(set(r['gate'] for r in rs))})
    allt = [r['timely']['pnl'] for r in rows if r['timely']]
    alll = [r['late']['pnl'] for r in rows if r['late']]
    both = [(r['timely']['pnl'], r['late']['pnl'], r['day']) for r in rows if r['timely'] and r['late']]
    out['overall'] = dict(n_late=len(rows), n_censored=n_cen, evaluable=len(allt), evaluable_late=len(alll),
                          coverage_pct=round(100 * len(allt) / max(1, len(rows) - n_cen), 1),
                          timely_mean=round(float(np.mean(allt)), 4) if allt else None,
                          timely_sum=round(float(np.sum(allt)), 2) if allt else None,
                          timely_ci=ci95_day_cluster([dict(v=r['timely']['pnl'], day=r['day']) for r in rows if r['timely']]),
                          timely_win=round(100 * sum(1 for x in allt if x > 0) / len(allt), 1) if allt else None,
                          timely_top1=round(float(np.mean(sorted(allt, reverse=True)[1:])), 4) if len(allt) > 1 else None,
                          timely_stress=round(sum(stress_pnl(x) for x in allt) / len(allt), 4) if allt else None,
                          late_mean=round(float(np.mean(alll)), 4) if alll else None,
                          late_sum=round(float(np.sum(alll)), 2) if alll else None,
                          late_ci=ci95_day_cluster([dict(v=r['late']['pnl'], day=r['day']) for r in rows if r['late']]),
                          delta_mean=round(float(np.mean([a - b for a, b, _ in both])), 4) if both else None,
                          delta_ci=ci95_day_cluster([dict(v=a - b, day=d) for a, b, d in both]),
                          paired_n=len(both),
                          median_late_sec=int(np.median([r['late_sec'] for r in rows if r['late_sec'] is not None])),
                          p90_late_sec=int(np.percentile([r['late_sec'] for r in rows if r['late_sec'] is not None], 90)))
    out['policy_cost'] = dict(
        timely_sum_all=round(float(np.sum(allt)), 2) if allt else None,
        timely_sum_positive_only=round(float(np.sum([x for x in allt if x > 0])), 2) if allt else None,
        timely_sum_negative_only=round(float(np.sum([x for x in allt if x <= 0])), 2) if allt else None,
        note='정책이 진입을 막아 실현되지 않은 (양수 합 + 음수 합). 음수면 정책이 이득.')
    return out


def main():
    con = sqlite3.connect('file:' + f'{SNAP}/p78_shadow.db' + '?mode=ro', uri=True)
    con.row_factory = sqlite3.Row
    sigs = [dict(r) for r in con.execute("select * from signals where status='LATE_RECOVERY'")]
    con.close()
    a = evaluate('snapshot', sigs)
    b = evaluate('full', sigs)
    out = {'n_signals': len(sigs), 'snapshot': summarize(a, 'snapshot'), 'full': summarize(b, 'full'),
           'note': 'snapshot=스냅샷(04:26) 이내 봉만·미완결 제외 / full=실행시점(05:0x)까지 수집된 봉 전체'}
    jdump(a, 'late_rows.json')
    jdump(b, 'late_rows_full.json')
    jdump(out, 'late.json')
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == '__main__':
    main()
