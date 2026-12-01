"""탐색 2: 결정행/라벨 가능성 확인 (스크래치)."""
import json, gzip, collections, datetime as dt
import numpy as np

KST = dt.timezone(dt.timedelta(hours=9))
BASE = '.p55_ws/sessions/s1/events'
T0 = int(dt.datetime(2026, 11, 22, 9, 11, tzinfo=KST).timestamp())


def rows(p):
    op = gzip.open if p.endswith('.gz') else open
    with op(p, 'rt') as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def main():
    bk = collections.defaultdict(list)
    tr = collections.defaultdict(list)
    for p in [f'{BASE}/book_20261122_09.jsonl.gz', f'{BASE}/book_20261122_10.jsonl']:
        for r in rows(p):
            bk[r['c']].append(r)
    for p in [f'{BASE}/trades_20261122_09.jsonl.gz', f'{BASE}/trades_20261122_10.jsonl']:
        for r in rows(p):
            tr[r['c']].append(r)
    codes = sorted(bk)
    for c in codes:
        bk[c].sort(key=lambda r: r['t'])
        tr[c].sort(key=lambda r: r['ts'] or r['t'])
    # 30초 격자
    grid = list(range(T0 * 1000 + 30000, (T0 + 4234) * 1000, 30000))
    n_valid = 0
    n_lbl15 = 0
    surge = collections.Counter()
    per_code = collections.Counter()
    rows_kept = []
    for c in codes:
        B = bk[c]
        T = tr[c]
        bt = np.array([b['t'] for b in B], dtype=np.int64)
        tt = np.array([(t['ts'] or t['t']) for t in T], dtype=np.int64)
        bmid = np.array([(b['ba'] + b['bb']) / 2.0 for b in B])
        for g in grid:
            i = int(np.searchsorted(bt, g, 'right')) - 1
            if i < 0 or g - bt[i] > 30000:
                continue
            j0 = int(np.searchsorted(tt, g - 30000, 'left'))
            j1 = int(np.searchsorted(tt, g, 'right'))
            if j1 - j0 < 1:
                continue
            n_valid += 1
            per_code[c] += 1
            # forward
            fidx = int(np.searchsorted(bt, g + 900000, 'right'))
            if bt[-1] >= g + 870000 and bt[i] <= g:
                fwd = bmid[i:fidx]
                if len(fwd) > 5:
                    n_lbl15 += 1
                    mx = fwd.max() / bmid[i] - 1
                    if mx >= 0.05:
                        surge['5'] += 1
                    if mx >= 0.03:
                        surge['3'] += 1
                    if mx >= 0.02:
                        surge['2'] += 1
                    rows_kept.append((c, g, bmid[i], mx))
    print('valid rows', n_valid, 'with 15m fwd', n_lbl15, 'surge counts', dict(surge))
    print('codes with rows', len(per_code), 'top', per_code.most_common(12))
    # 격자 간격 15초로 늘리면?
    # 시장별 관측 지속
    print('per-code rows dist', np.percentile(list(per_code.values()), [10, 50, 90]) if per_code else None)
    # 상위 상승
    rows_kept.sort(key=lambda x: -x[3])
    print('top fwd', [(c, dt.datetime.fromtimestamp(g/1000, KST).strftime('%H:%M:%S'), round(mx * 100, 2)) for c, g, p, mx in rows_kept[:10]])


if __name__ == '__main__':
    main()
