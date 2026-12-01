"""#7 시간대 게이트 — UP 09~12시(KST) 배제/유지 동일 표본 A/B.

표본: GEN3 570청산, 청산은 현행 120분 시간만기(원장 규칙)로 1분봉 재현.
게이트는 '진입 시각의 KST 시'로 판정(보고서 §6-1과 동일 정의).
검증: 시간대별 표, 게이트별 성과(평균·합·CI·4폴드·스트레스·Top-K), 폴드 내 배제시간 성과(게이트 근거의 안정성).
"""
import sys, json, numpy as np
sys.path.insert(0, '<WORKSPACE>/research/.evo_20261124_track2')
from lib import *
from collections import defaultdict

FOLDS = (('F1', '2026-11-18', '2026-11-20'), ('F2', '2026-11-20', '2026-11-21'),
         ('F3', '2026-11-21', '2026-11-23'), ('F4', '2026-11-23', '2026-11-24'))
GATES = {
    'G0_전체(게이트없음)': [],
    'G1_EXCL_09_12': [9, 10, 11, 12],
    'G2_EXCL_10_11': [10, 11],
    'G3_EXCL_09_12_17_19': [9, 10, 11, 12, 17, 19],
    'G4_ONLY_14_20_21_23(반증용)': None,
}
POSITIVE_ONLY = [14, 20, 21, 23]


def summarize(rows, label):
    p = [r['v'] for r in rows]
    if not p:
        return dict(label=label, n=0)
    folds = {}
    for f, lo, hi in FOLDS:
        sub = [r['v'] for r in rows if lo <= r['day'] < hi]
        folds[f] = dict(n=len(sub), mean=round(float(np.mean(sub)), 4) if sub else None,
                        sum=round(float(np.sum(sub)), 2) if sub else None)
    return dict(label=label, n=len(p), mean=round(float(np.mean(p)), 4), sum=round(float(np.sum(p)), 2),
                win_pct=round(100 * sum(1 for x in p if x > 0) / len(p), 1),
                ci95_day=ci95_day_cluster(rows), folds=folds,
                fold_pos=sum(1 for f in folds.values() if (f['mean'] or 0) > 0),
                topk=topk_excluded(p), stress_mean=round(sum(stress_pnl(x) for x in p) / len(p), 4),
                stress_sum=round(sum(stress_pnl(x) for x in p), 2))


def main():
    d = load_gen3()
    closed = [t for t in d['closed'] if t.get('pnl_pct') is not None and t.get('entry_ts_epoch')]
    # 10_exit_ab 재현 손익 사용
    meta = {m['id']: m for m in json.load(open(f'{DIR}/out/exit_meta.json'))}
    ab = json.load(open(f'{DIR}/out/exit_ab.json'))
    # 청산규칙별 손익을 다시 계산하지 않고 exit_ab의 규칙별 결과를 id로 붙인다
    import importlib.util
    rule_rows = {}
    for name in ('R00_TIME120(원장현행)', 'R19_TIME180'):
        rule_rows[name] = None
    # exit_ab.json에는 id별 값이 없으므로 여기서 재계산(동일 코드 재사용)
    from importlib.machinery import SourceFileLoader
    ex = SourceFileLoader('ex2', f'{DIR}/10_exit_ab.py').load_module()
    rows = []
    for t in closed:
        bars = up_sym_bars(t['symbol'])
        t0 = int(t['entry_ts_epoch']); entry = float(t['entry_price'])
        ts, o, h, l, c = ex.build_path(bars, t0)
        if not ts:
            continue
        r = ex.run_rule(dict(kind='TIME', hz=120, sl=False), entry, ts, o, h, l, c)
        rows.append(dict(id=t['id'], day=kst_day(t0), hour=kst_hour(t0), v=round(pnl_pct(entry, r[1]), 4),
                         ledger=t['pnl_pct'], mfe=t.get('mfe_pct')))
    out = {'n': len(rows), 'hour_table': {}, 'gates': {}, 'gate_interaction': {}, 'folds_excluded': {}}
    byh = defaultdict(list)
    for r in rows:
        byh[r['hour']].append(r)
    for hh in sorted(byh):
        rs = byh[hh]
        out['hour_table'][f'{hh:02d}'] = dict(n=len(rs), mean=round(float(np.mean([x['v'] for x in rs])), 4),
                                              sum=round(float(np.sum([x['v'] for x in rs])), 2),
                                              ci95_day=ci95_day_cluster([dict(v=x['v'], day=x['day']) for x in rs]))
    allrows = [dict(v=r['v'], day=r['day']) for r in rows]
    out['gates']['G0_전체(게이트없음)'] = summarize(allrows, 'G0_전체(게이트없음)')
    for name, hours in GATES.items():
        if name.startswith('G0'):
            continue
        if hours is None:
            sel = [r for r in rows if r['hour'] in POSITIVE_ONLY]
        else:
            sel = [r for r in rows if r['hour'] not in hours]
        s = summarize([dict(v=r['v'], day=r['day']) for r in sel], name)
        s['excluded_n'] = len(rows) - len(sel)
        s['excluded_hours'] = hours if hours is not None else POSITIVE_ONLY
        excl = [dict(v=r['v'], day=r['day']) for r in rows if r not in sel]
        if excl:
            s['excluded'] = dict(n=len(excl), mean=round(float(np.mean([x['v'] for x in excl])), 4),
                                 sum=round(float(np.sum([x['v'] for x in excl])), 2),
                                 ci95_day=ci95_day_cluster(excl))
            # 짝 비교(게이트 − 전체)
            inc = {r['id']: r['v'] for r in sel}
            pairs = [dict(v=inc[r['id']] - r['v'] if r['id'] in inc else -r['v'], day=r['day']) for r in rows]
            s['paired_delta_sum'] = round(float(np.sum([x['v'] for x in pairs])), 2)
        out['gates'][name] = s
    # 배제 시간대의 폴드별 성과 — 게이트 근거 자체의 안정성
    for name, hours in (('G1_EXCL_09_12', [9, 10, 11, 12]), ('G2_EXCL_10_11', [10, 11])):
        for f, lo, hi in FOLDS:
            sub = [r for r in rows if lo <= r['day'] < hi and r['hour'] in hours]
            out['folds_excluded'].setdefault(name, {})[f] = dict(
                n=len(sub), mean=round(float(np.mean([x['v'] for x in sub])), 4) if sub else None,
                sum=round(float(np.sum([x['v'] for x in sub])), 2) if sub else None)
    # 다른 청산규칙(180분)에서도 게이트가 유효한가 — 규칙×게이트 상호작용
    for hz in (60, 180):
        rr = []
        for t in closed:
            bars = up_sym_bars(t['symbol'])
            t0 = int(t['entry_ts_epoch']); entry = float(t['entry_price'])
            ts, o, h, l, c = ex.build_path(bars, t0)
            if not ts:
                continue
            r = ex.run_rule(dict(kind='TIME', hz=hz, sl=False), entry, ts, o, h, l, c)
            rr.append(dict(day=kst_day(t0), hour=kst_hour(t0), v=pnl_pct(entry, r[1])))
        base = [x['v'] for x in rr]
        gated = [x['v'] for x in rr if x['hour'] not in (9, 10, 11, 12)]
        out['gate_interaction'][f'TIME{hz}'] = dict(
            base_mean=round(float(np.mean(base)), 4), gated_mean=round(float(np.mean(gated)), 4),
            base_sum=round(float(np.sum(base)), 2), gated_sum=round(float(np.sum(gated)), 2),
            excluded_mean=round(float(np.mean([x['v'] for x in rr if x['hour'] in (9, 10, 11, 12)])), 4))
    # permutation: 시간 라벨을 섞었을 때 4연속 시간블록 최솟값 분포
    rng = np.random.default_rng(3)
    v = np.array([r['v'] for r in rows]); h = np.array([r['hour'] for r in rows])
    obs = float(np.mean([r['v'] for r in rows if r['hour'] in (9, 10, 11, 12)]))
    null = []
    for _ in range(20000):
        perm = rng.permutation(h); best = 9e9
        for st in range(1, 20):
            sel = v[np.isin(perm, list(range(st, st + 4)))]
            if len(sel) >= 60: best = min(best, sel.mean())
        null.append(best)
    out['gate_permutation'] = dict(observed_block_mean=round(obs, 4), trials=20000,
                                   p_value=round(float((np.array(null) <= obs).mean()), 6),
                                   note='시간 라벨 셔플 귀무에서 연속 4시간 블록 최솟값이 관측치 이하일 확률')
    jdump(out, 'time_gate.json')
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == '__main__':
    main()
