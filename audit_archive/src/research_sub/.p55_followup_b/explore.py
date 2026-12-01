"""탐색용 스크래치(최종 산출물 아님). s1 미시구조 데이터 밀도 확인."""
import json, gzip, collections, datetime as dt
import numpy as np

KST = dt.timezone(dt.timedelta(hours=9))
BASE = '.p55_ws/sessions/s1/events'


def rows(p):
    op = gzip.open if p.endswith('.gz') else open
    with op(p, 'rt') as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def load():
    tr = collections.defaultdict(list)
    bk = collections.defaultdict(list)
    cdl = collections.defaultdict(dict)
    t2 = collections.defaultdict(list)
    for p in [f'{BASE}/trades_20261122_09.jsonl.gz', f'{BASE}/trades_20261122_10.jsonl']:
        for r in rows(p):
            tr[r['c']].append((r['ts'] or r['t'], r['p'],
                               (r['v'] if r['v'] and r['v'] > 0 else 0.0),
                               (r['v'] or 0.0) * (r['p'] or 0.0), r['ab']))
    for p in [f'{BASE}/book_20261122_09.jsonl.gz', f'{BASE}/book_20261122_10.jsonl']:
        for r in rows(p):
            bk[r['c']].append(r)
    for p in [f'{BASE}/candles_20261122_09.jsonl.gz', f'{BASE}/candles_20261122_10.jsonl']:
        for r in rows(p):
            cdl[r['c']][r['b']] = r
    for p in [f'{BASE}/tier2_20261122_09.jsonl.gz', f'{BASE}/tier2_20261122_10.jsonl']:
        for r in rows(p):
            t2[r['m']].append((r['t'], r['a']))
    return tr, bk, cdl, t2


if __name__ == '__main__':
    tr, bk, cdl, t2 = load()
    for c in tr:
        tr[c].sort()
    for c in bk:
        bk[c].sort(key=lambda r: r['t'])
    codes = sorted(set(tr) | set(bk))
    t0 = 1795309860  # 09:11:00 KST
    import time
    t0 = int(dt.datetime(2026, 11, 22, 9, 11, tzinfo=KST).timestamp())
    print('codes', len(codes), 'window start', t0)
    # per-market: minutes with >=1 book, >=1 trade
    tot_min = 0
    full = 0
    for c in codes:
        bm = {b['t'] // 60000 for b in bk.get(c, [])}
        tm = {t // 60000 for t, *_ in tr.get(c, [])}
        span = max(bm | tm) - min(bm | tm) + 1 if (bm or tm) else 0
        tot_min += span
        full += len(bm & tm)
    print('market-minutes (span)', tot_min, 'both book+trade', full)
    # distribution of books per market-minute
    cnt = []
    for c in codes:
        cc = collections.Counter(b['t'] // 60000 for b in bk.get(c, []))
        cnt.extend(cc.values())
    print('books per market-minute: n', len(cnt), 'median', np.median(cnt), 'p10', np.percentile(cnt, 10), 'p90', np.percentile(cnt, 90), 'max', max(cnt))
    tcnt = []
    for c in codes:
        cc = collections.Counter(t // 60000 for t, *_ in tr.get(c, []))
        tcnt.extend(cc.values())
    print('trades per market-minute: n', len(tcnt), 'median', np.median(tcnt), 'p90', np.percentile(tcnt, 90), 'max', max(tcnt), 'zero-min share', sum(1 for v in tcnt if v == 0) / len(tcnt))
    # how long each market was observed continuously
    lens = []
    for c in codes:
        bm = sorted({b['t'] // 60000 for b in bk.get(c, [])})
        if not bm:
            continue
        run = 1
        best = 1
        for a, b in zip(bm, bm[1:]):
            if b == a + 1:
                run += 1
                best = max(best, run)
            else:
                run = 1
        lens.append(best)
    print('longest continuous book minutes: median', np.median(lens), 'p90', np.percentile(lens, 90), 'max', max(lens))
    print(dt.datetime.fromtimestamp(t0, KST))
