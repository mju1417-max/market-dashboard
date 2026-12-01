"""#6 슬롯 정책 실험 — 3 vs 5 vs 10 vs 무제한 + 동시 신호 우선순위.

원천 A: GEN3 전진원장 570청산 (6일, 실제 진입·청산 시각/손익).
원천 B: P78 Shadow UP 신호(실제 score 보유, 6시간) — 손익은 P78 정책(TP +2%/SL -1.5%/120분)으로 1분봉 재계산.
자본: 슬롯 N 균등(1/N). 누적손익은 청산 시점 가산, MDD는 그 곡선. 단위 %(계좌 기준).
우선순위: 같은 시각(같은 분/같은 5분 회차)에 후보가 여럿일 때만 점수 정렬이 의미를 가진다.
"""
import sys, json, numpy as np
sys.path.insert(0, '<WORKSPACE>/research/.evo_20261124_track2')
from lib import *
import sqlite3
from importlib.machinery import SourceFileLoader
ex = SourceFileLoader('ex', '<WORKSPACE>/research/.evo_20261124_track2/10_exit_ab.py').load_module()


def simulate(events, nslots, priority=None, round_sec=None):
    """events: ts, exit_ts, pnl, score
    우선순위 판단 단위 = round_sec(초) (None이면 같은 ts만).
    반환: taken(각 이벤트 1회), skipped(1회)"""
    ev = sorted(events, key=lambda e: e['ts'])
    slots = []          # free_at 목록
    taken, skipped = [], []
    # 라운드(같은 time bucket) 단위 처리
    bucket = round_sec or 1
    groups = {}
    for e in ev:
        key = e['ts'] // bucket
        groups.setdefault(key, []).append(e)
    for key in sorted(groups):
        t = min(e['ts'] for e in groups[key])
        slots = [s for s in slots if s > t]          # t 시점에 free
        cands = groups[key]
        if priority == 'score':
            cands = sorted(cands, key=lambda e: -(e.get('score') or 0))
        else:
            cands = sorted(cands, key=lambda e: e['ts'])
        for e in cands:
            if len(slots) < nslots:
                # 대기 후 체결이면 체결 시각을 t로, 만기는 원 진입 기준 그대로(보수적: 손익 변경 없음 = 낙관 아님)
                taken.append(e)
                slots.append(e['exit_ts'])
            else:
                skipped.append(e)
    return taken, skipped


def curve(taken, nslots):
    if not taken:
        return dict(total_pct=0.0, mdd_pct=0.0, n=0, mean_pnl=None)
    rows = sorted(taken, key=lambda e: e['exit_ts'])
    w = 1.0 / nslots
    eq = 0.0; peak = 0.0; mdd = 0.0
    for r in rows:
        eq += r['pnl'] * w
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
    return dict(total_pct=round(eq, 3), mdd_pct=round(mdd, 3), n=len(rows),
                mean_pnl=round(float(np.mean([r['pnl'] for r in rows])), 4),
                sum_pnl=round(float(np.sum([r['pnl'] for r in rows])), 2))


def summarize(taken, skipped, n, label, policy):
    c = curve(taken, n)
    pn = [t['pnl'] for t in taken]
    return dict(label=label, slots=n, policy=policy, taken=len(taken), skipped=len(skipped), **c,
                ci95_day=ci95_day_cluster([dict(v=t['pnl'], day=t['day']) for t in taken]),
                top1_mean=round(float(np.mean(sorted(pn, reverse=True)[1:])), 4) if len(pn) > 2 else None,
                stress_total=round(sum(stress_pnl(x) for x in pn) / n, 3),
                folds={f: dict(n=sum(1 for t in taken if lo <= t['day'] < hi),
                               mean=round(float(np.mean([t['pnl'] for t in taken if lo <= t['day'] < hi])), 4)
                               if any(lo <= t['day'] < hi for t in taken) else None)
                       for f, lo, hi in (('F1', '2026-11-18', '2026-11-20'), ('F2', '2026-11-20', '2026-11-21'),
                                         ('F3', '2026-11-21', '2026-11-23'), ('F4', '2026-11-23', '2026-11-24'))},
                skipped_mean=round(float(np.mean([s['pnl'] for s in skipped])), 4) if skipped else None,
                skipped_sum=round(float(np.sum([s['pnl'] for s in skipped])), 2) if skipped else None,
                skipped_winners=sum(1 for s in skipped if s['pnl'] > 0),
                skipped_mfe_ge2=sum(1 for s in skipped if (s.get('mfe') or 0) >= 2.0))


def main():
    out = {}
    # ---------------- A. GEN3 ----------------
    # 손익은 완전봉 재현(120분 만기) 값, 청산 시각은 진입+7200초(명목)로 통일
    raws = json.load(open(f'{DIR}/out/stress_raw.json'))
    ev = [dict(ts=int(r['ts']), exit_ts=int(r['ts']) + 7200, pnl=float(r['v120']),
               score=(r.get('turn') or 0), sym=r['symbol'], id=r['id'],
               day=r['day'], mfe=r.get('mfe')) for r in raws]
    A = {}
    for n in (3, 5, 10):
        taken, skipped = simulate(ev, n)
        A[f'{n}'] = summarize(taken, skipped, n, f'{n}슬롯 FIFO', 'fifo')
        if n in (3, 5, 10):
            t2, s2 = simulate(ev, n, priority='score', round_sec=60)
            A[f'{n}_score1m'] = summarize(t2, s2, n, f'{n}슬롯 점수우선(같은 분)', 'score')
    from collections import Counter
    c = Counter(e['ts'] for e in ev)
    # 무제한: 동시 보유 최대치를 자본 단위로(공정 비교)
    from collections import Counter as _C
    pts0 = sorted(set([(e['ts'], 1) for e in ev] + [(e['exit_ts'], -1) for e in ev]))
    cur = 0; mx = 0
    for _, dv in pts0:
        cur += dv; mx = max(mx, cur)
    taken, skipped = simulate(ev, 10**6)
    A['unlimited'] = summarize(taken, skipped, max(mx, 1), f'무제한(자본 1/{mx})', 'fifo')
    A['unlimited']['max_concurrent'] = mx
    A['concurrency'] = dict(signals=len(ev), distinct_minutes=len(c), max_same_minute=max(c.values()),
                            minutes_ge3=sum(1 for v in c.values() if v >= 3),
                            minutes_ge5=sum(1 for v in c.values() if v >= 5))
    # 점유율(3/5/10): 관측 구간에서 슬롯이 차 있던 시간 비율
    pts = sorted(set([e['ts'] for e in ev] + [e['exit_ts'] for e in ev]))
    occ = {}
    for n in (3, 5, 10):
        busy = 0.0
        for a, b in zip(pts, pts[1:]):
            cur = sum(1 for e in ev if e['ts'] < a and e['exit_ts'] > a)
            busy += (b - a) * min(1.0, cur / n)
        occ[str(n)] = round(busy / (pts[-1] - pts[0]) * 100, 1)
    A['occupancy_pct'] = occ
    out['A_gen3'] = A

    # ---------------- B. P78 UP ----------------
    con = sqlite3.connect('file:'+f'{SNAP}/p78_shadow.db'+'?mode=ro', uri=True); con.row_factory = sqlite3.Row
    sigs = [dict(r) for r in con.execute("select * from signals where market='UP' and status!='LATE_RECOVERY'")]
    Bev = []; slot_full = []
    for s in sigs:
        bars = up_sym_bars(s['symbol'])
        cand = s['sim_entry_ts'] or s['entry_plan_ts'] or ((s['decision_ts'] or 0) + 60)
        if not cand:
            continue
        start = ((cand + 59) // 60) * 60
        px = None
        for k in range(start, start + 301, 60):
            if bars.get(k):
                start, px = k, bars[k][3]; break
        if px is None:
            continue
        ts, o, h, l, c = ex.build_path(bars, start)
        r = ex.run_rule(dict(kind='TPSL', tp=2.0, sl=True), px, ts, o, h, l, c)
        if r is None:
            continue
        ets, epx, reason = r
        rec = dict(ts=start, exit_ts=ets, pnl=round(pnl_pct(px, epx), 4), score=float(s['score'] or 0),
                   sym=s['symbol'], id=s['sig_id'], gate=s['gate'], status=s['status'], reason=reason,
                   day=kst_day(start))
        Bev.append(rec)
        if s['gate'] == 'SLOT_FULL':
            slot_full.append(rec)
    B = {}
    for n in (3, 5, 10):
        taken, skipped = simulate(Bev, n, priority='fifo')
        B[f'{n}_fifo'] = summarize(taken, skipped, n, f'{n}슬롯 FIFO', 'fifo')
        if True:
            t2, s2 = simulate(Bev, n, priority='score', round_sec=300)
            B[f'{n}_score'] = summarize(t2, s2, n, f'{n}슬롯 점수우선(같은 5분 회차)', 'score')
    taken, skipped = simulate(Bev, 10**6)
    B['unlimited'] = summarize(taken, skipped, len(Bev), f'무제한(자본 1/{len(Bev)})', 'fifo')
    B['input'] = dict(signals=len(sigs), evaluable=len(Bev), window_min=round((max(x['exit_ts'] for x in Bev) - min(x['ts'] for x in Bev)) / 60, 1),
                      slot_full_n=len(slot_full),
                      slot_full_mean=round(float(np.mean([x['pnl'] for x in slot_full])), 4) if slot_full else None,
                      slot_full_sum=round(float(np.sum([x['pnl'] for x in slot_full])), 2) if slot_full else None,
                      slot_full_winners=sum(1 for x in slot_full if x['pnl'] > 0),
                      cards=[{k: x[k] for k in ('sym', 'pnl', 'score', 'reason')} for x in Bev if 'CARDS' in x['sym']])
    out['B_p78_up'] = B
    jdump(Bev, 'slots_p78_events.json')
    jdump(ev, 'slots_gen3_events.json')
    jdump(out, 'slots.json')
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == '__main__':
    main()
