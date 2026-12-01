"""#3 청산 규칙 A/B (v2) — GEN3 570건 동일 진입, 청산 규칙만 교체.

진입: 원장 entry_ts_epoch / entry_price (동일 표본·동일 비용 0.20%).
경로: 1분봉 (upbit_1m.db, mode=ro). 무거래 분은 직전 종가 carry-forward.
      11-19 UTC 실측: 원장 DB 봉 집합·종가가 공식 90일 아카이브와 100% 일치(무거래 분이 결손이 아님).
원칙: 같은 봉에서 SL·TP 동시 접촉 시 SL 우선(낙관 편향 제거). 트레일 peak은 직전 봉까지.
"""
import sys, json, numpy as np
sys.path.insert(0, '<WORKSPACE>/research/.evo_20261124_track2')
from lib import *

MAXH = 240  # 경로 최대 240분


def build_path(bars, t0, horizon_min=MAXH):
    ts = []; o = []; h = []; l = []; c = []
    keys = sorted(k for k in bars if k <= t0)
    prev = bars[keys[-1]][3] if keys else None
    for m in range(t0 + 60, t0 + horizon_min * 60 + 1, 60):
        b = bars.get(m)
        if b is None:
            if prev is None:
                continue
            ts.append(m); o.append(prev); h.append(prev); l.append(prev); c.append(prev)
        else:
            ts.append(m); o.append(b[0]); h.append(b[1]); l.append(b[2]); c.append(b[3]); prev = b[3]
    return ts, o, h, l, c


def run_rule(rule, entry, ts, o, h, l, c):
    if not ts:
        return None
    hz = rule.get('hz', 120)
    end_ts = ts[0] + hz * 60 - 1
    idx_end = max(i for i, t in enumerate(ts) if t <= end_ts) if ts[0] <= end_ts else len(ts) - 1
    ne = entry * 1.001
    slp = rule.get('slp', 1.5)
    sl = ne * (1 - slp / 100.0)
    kind = rule['kind']
    mfe = 0.0; peak = entry
    for i in range(idx_end + 1):
        t = ts[i]; hi, lo, op, cl = h[i], l[i], o[i], c[i]
        if rule.get('sl', True) and kind != 'TIME':
            if op <= sl: return t, op, 'SL(갭)'
            if lo <= sl: return t, sl, 'SL'
        if kind == 'TPSL':
            tp = ne * (1 + rule['tp'] / 100.0)
            if op >= tp: return t, op, 'TP(갭)'
            if hi >= tp: return t, tp, 'TP'
        elif kind == 'TRAIL':
            lvl = peak * (1 - rule['x'] / 100.0)
            if peak >= entry * (1 + rule.get('act', 0.0) / 100.0) and peak > entry and lvl > sl:
                if op <= lvl: return t, op, 'TRAIL(갭)'
                if lo <= lvl: return t, lvl, 'TRAIL'
        elif kind == 'TPTRAIL':
            tp = ne * (1 + rule['tp'] / 100.0)
            if peak >= tp:
                lvl = peak * (1 - rule['x'] / 100.0)
                if lvl > sl:
                    if op <= lvl: return t, op, 'TPTRAIL(갭)'
                    if lo <= lvl: return t, lvl, 'TPTRAIL'
        elif kind == 'GIVEBACK':
            if peak >= entry * (1 + rule['act'] / 100.0):
                lvl = entry * (1 + (peak / entry - 1) * (1 - rule['give'] / 100.0))
                if lvl > sl * 1.0001:
                    if op <= lvl: return t, op, 'GIVE(갭)'
                    if lo <= lvl: return t, lvl, 'GIVE'
        elif kind == 'NOPROG':
            if i == rule['n'] - 1 and mfe < rule['th']:
                return t, cl, '무반응%d분' % rule['n']
        elif kind == 'STRUCT':
            if cl < rule['lvl']:
                return t, cl, '구조이탈'
        if hi > peak: peak = hi
        if (hi / entry - 1) * 100 > mfe: mfe = (hi / entry - 1) * 100
    return ts[idx_end], c[idx_end], '시간%d분' % hz


RULES = {
    'R00_TIME120(원장현행)': dict(kind='TIME', hz=120, sl=False),
    'R01_TIME30': dict(kind='TIME', hz=30, sl=False),
    'R02_TIME60': dict(kind='TIME', hz=60, sl=False),
    'R03_TIME90': dict(kind='TIME', hz=90, sl=False),
    'R19_TIME180': dict(kind='TIME', hz=180, sl=False),
    'R20_TIME240': dict(kind='TIME', hz=240, sl=False),
    'R04_TPSL_2.0_1.5': dict(kind='TPSL', tp=2.0, sl=True),
    'R05_TPSL_1.0_1.5': dict(kind='TPSL', tp=1.0, sl=True),
    'R06_TPSL_1.5_1.0': dict(kind='TPSL', tp=1.5, sl=True, slp=1.0),
    'R21_TP1.0_NOSL': dict(kind='TPSL', tp=1.0, sl=False),
    'R22_TP1.5_NOSL': dict(kind='TPSL', tp=1.5, sl=False),
    'R23_TP2.0_NOSL': dict(kind='TPSL', tp=2.0, sl=False),
    'R24_TP3.0_NOSL': dict(kind='TPSL', tp=3.0, sl=False),
    'R07_TRAIL_0.8': dict(kind='TRAIL', x=0.8, act=0),
    'R08_TRAIL_1.0': dict(kind='TRAIL', x=1.0, act=0),
    'R09_TRAIL_1.5': dict(kind='TRAIL', x=1.5, act=0),
    'R10_TRAIL_1.0_ACT1': dict(kind='TRAIL', x=1.0, act=1.0),
    'R11_TRAIL_1.5_ACT1.5': dict(kind='TRAIL', x=1.5, act=1.5),
    'R25_TRAIL_1.5_ACT1.5_NOSL': dict(kind='TRAIL', x=1.5, act=1.5, sl=False),
    'R26_TP1.5_TRAIL1.0': dict(kind='TPTRAIL', tp=1.5, x=1.0),
    'R27_TP2.0_TRAIL1.0_NOSL': dict(kind='TPTRAIL', tp=2.0, x=1.0, sl=False),
    'R12_GIVE50_ACT1': dict(kind='GIVEBACK', give=50, act=1.0),
    'R13_GIVE40_ACT1.5': dict(kind='GIVEBACK', give=40, act=1.5),
    'R28_GIVE50_ACT1_NOSL': dict(kind='GIVEBACK', give=50, act=1.0, sl=False),
    'R14_NOPROG30': dict(kind='NOPROG', n=30, th=0.3),
    'R15_NOPROG60': dict(kind='NOPROG', n=60, th=0.3),
    'R16_STRUCT5': dict(kind='STRUCT', pre=5),
    'R17_STRUCT10': dict(kind='STRUCT', pre=10),
    'R18_ORACLE_MFE(상한)': dict(kind='ORACLE', sl=False),
}


def stats(rows, label):
    p = [r['v'] for r in rows]
    if not p:
        return dict(rule=label, n=0)
    folds = {}
    for f, lo, hi in (('F1', '2026-11-18', '2026-11-20'), ('F2', '2026-11-20', '2026-11-21'),
                      ('F3', '2026-11-21', '2026-11-23'), ('F4', '2026-11-23', '2026-11-24')):
        sub = [r['v'] for r in rows if lo <= r['day'] < hi]
        folds[f] = dict(n=len(sub), mean=round(float(np.mean(sub)), 4) if sub else None)
    sel = [r['v'] for r in rows if r['day'] < '2026-11-21']
    conf = [r['v'] for r in rows if r['day'] >= '2026-11-21']
    return dict(rule=label, n=len(p), mean=round(float(np.mean(p)), 4), median=round(float(np.median(p)), 4),
                sum=round(float(np.sum(p)), 2), win_pct=round(100 * sum(1 for x in p if x > 0) / len(p), 1),
                ci95_day=ci95_day_cluster(rows), ci95_plain=ci95_plain(p), folds=folds,
                fold_pos=sum(1 for f in folds.values() if (f['mean'] or 0) > 0),
                sel_mean=round(float(np.mean(sel)), 4) if sel else None,
                conf_mean=round(float(np.mean(conf)), 4) if conf else None,
                topk=topk_excluded(p), stress_mean=round(sum(stress_pnl(x) for x in p) / len(p), 4))


def main():
    d = load_gen3()
    closed = [t for t in d['closed'] if t.get('pnl_pct') is not None and t.get('entry_ts_epoch') and t.get('entry_price')]
    per_rule = {k: [] for k in RULES}
    meta_rows = []
    for t in closed:
        bars = up_sym_bars(t['symbol'])
        t0 = int(t['entry_ts_epoch']); entry = float(t['entry_price'])
        ts, o, h, l, c = build_path(bars, t0)
        day = kst_day(t0)
        if not ts:
            continue
        pre = bars_between(bars, t0 - 600, t0)
        for name, rule in RULES.items():
            if rule['kind'] == 'ORACLE':
                mfe = max((hh / entry - 1) * 100 for hh in h[:121])
                pnl = pnl_pct(entry, entry * (1 + mfe / 100))
                per_rule[name].append(dict(v=pnl, day=day, id=t['id']))
                continue
            r2 = dict(rule)
            if rule['kind'] == 'STRUCT':
                lows = [b[3] for b in pre[-rule['pre']:]] or [entry]
                r2['lvl'] = min(lows)
            out = run_rule(r2, entry, ts, o, h, l, c)
            if out is None:
                continue
            ets, epx, reason = out
            pnl = pnl_pct(entry, epx)
            per_rule[name].append(dict(v=pnl, day=day, id=t['id'], exit_ts=ets, exit_px=epx, reason=reason,
                                       hold_min=(ets - t0) / 60))
        meta_rows.append(dict(id=t['id'], day=day, symbol=t['symbol'], ledger=t['pnl_pct'],
                              mfe=t.get('mfe_pct'), mae=t.get('mae_pct'), nmin=len(ts)))
    out = {'n_trades': len(meta_rows), 'rules': {}}
    for name, rows in per_rule.items():
        s = stats(rows, name)
        hm = [r['hold_min'] for r in rows if r.get('hold_min') is not None]
        s['hold_med_min'] = round(float(np.median(hm)), 1) if hm else None
        if rows and rows[0].get('reason'):
            from collections import Counter
            s['exit_reasons'] = dict(Counter(r['reason'] for r in rows))
        out['rules'][name] = s
    dif = [r['v'] - r['ledger'] for name, r in
           ((n, x) for n, rows in per_rule.items() if n == 'R00_TIME120(원장현행)' for x in rows)
           for r in []]
    lg = {m['id']: m['ledger'] for m in meta_rows}
    dif = [x['v'] - lg[x['id']] for x in per_rule['R00_TIME120(원장현행)']]
    out['ledger_vs_replay'] = dict(n=len(dif), mean_diff=round(float(np.mean(dif)), 4),
                                   sd_diff=round(float(np.std(dif)), 4),
                                   within_001=int(sum(1 for x in dif if abs(x) < 1e-2)),
                                   within_10=int(sum(1 for x in dif if abs(x) < 0.1)))
    mfe = [m['mfe'] for m in meta_rows if m['mfe'] is not None]
    out['mfe_context'] = dict(mean_mfe=round(float(np.mean(mfe)), 3), median_mfe=round(float(np.median(mfe)), 3),
                              pct_pos_mfe=round(100 * sum(1 for x in mfe if x > 0) / len(mfe), 1))
    jdump(out, 'exit_ab.json')
    jdump(meta_rows, 'exit_meta.json')
    print(json.dumps({k: v for k, v in out.items() if k != 'rules'}, ensure_ascii=False, indent=1))
    for k, v in out['rules'].items():
        print(f"{k:26s} n={v['n']:3d} mean={v['mean']:+.4f} med={v['median']:+.3f} ciP={v['ci95_plain']} "
              f"folds={[v['folds'][f]['mean'] for f in ('F1','F2','F3','F4')]} top1={v['topk']['top1']['mean']:+.3f} stress={v['stress_mean']:+.3f} hold={v['hold_med_min']}")


if __name__ == '__main__':
    main()
