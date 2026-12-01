"""트랙2 공통 라이브러리 — 원천 DB mode=ro, 비용 규약 GEN3와 동일.

비용 규약(forward_tracker.settle_open과 동일):
  net_entry = entry * (1 + fee_entry 0.001)
  exit_net  = exit  * (1 - fee_exit 0.001)
  pnl_pct   = (exit_net / net_entry - 1) * 100
  → 왕복 0.20%
스트레스: '비용 2배'= 편도 0.2%(왕복 0.4%) + '슬리피지 +20bp'= 왕복 0.2%p 차감 → 총 -0.4%p 차감(문서 규약).
"""
import json, math, sqlite3, os
from collections import defaultdict
import numpy as np

WS = '<WORKSPACE>'
UP_DB = f'{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db'
US_DB = f'{WS}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db'
DIR = f'{WS}/research/.evo_20261124_track2'
SNAP = f'{DIR}/snap'
import datetime as _dt
_META = json.load(open(f'{DIR}/snap/meta.json'))
SNAP_EPOCH = int(_dt.datetime.fromisoformat(_META['snapshot_at_kst']).timestamp())  # 조회 상한(이 시각 이후 봉은 쓰지 않음)
FEE = 0.001          # 편도 수수료
SLIP = 0.0           # 원장 규약: slip=0, 수수료만


def pnl_pct(entry, exit_, fee=FEE, slip=0.0):
    net_entry = entry * (1 + fee + slip)
    exit_net = exit_ * (1 - fee - slip)
    return (exit_net / net_entry - 1.0) * 100.0


def stress_pnl(pnl, cost_x2=True, extra_slip_bp=20):
    """검증 편의용 근사: 왕복 0.2%p 추가(비용 2배) + 0.2%p(20bp) 슬리피지 차감."""
    c = 0.2 if cost_x2 else 0.0
    return pnl - c - extra_slip_bp / 100.0


def mean(xs):
    return float(np.mean(xs)) if len(xs) else None


def ci95_day_cluster(items, key='day', B=2000, seed=7, stat=np.mean):
    """거래일 클러스터 부트스트랩 95% CI (items: list of dict with 'v'와 key)."""
    by = defaultdict(list)
    for it in items:
        by[it[key]].append(it['v'])
    days = list(by.keys())
    if len(days) < 2:
        return None
    rng = np.random.default_rng(seed)
    vals = []
    arr = {d: np.array(v, dtype=float) for d, v in by.items()}
    for _ in range(B):
        pick = rng.choice(len(days), size=len(days), replace=True)
        pool = np.concatenate([arr[days[i]] for i in pick])
        vals.append(stat(pool))
    lo, hi = np.percentile(vals, [2.5, 97.5])
    return [round(float(lo), 4), round(float(hi), 4)]


def ci95_plain(xs):
    if len(xs) < 3:
        return None
    m = float(np.mean(xs)); sd = float(np.std(xs)); se = sd / math.sqrt(len(xs))
    return [round(m - 1.96 * se, 4), round(m + 1.96 * se, 4)]


def topk_excluded(pnls, ks=(0, 1, 3, 5)):
    s = sorted(pnls, reverse=True)
    out = {}
    for k in ks:
        part = s[k:]
        out[f'top{k}'] = dict(n=len(part), mean=round(float(np.mean(part)), 4) if part else None,
                              sum=round(float(np.sum(part)), 3) if part else None)
    return out


_UP_CACHE = {}
_US_CACHE = {}


def up_sym_bars(symbol, db=UP_DB, cache=_UP_CACHE):
    """returns dict ts(int, UTC epoch sec) → (o,h,l,c)"""
    if symbol in cache:
        return cache[symbol]
    con = sqlite3.connect('file:' + db + '?mode=ro', uri=True)
    con.execute('PRAGMA query_only=ON')
    rows = con.execute('select strftime("%s", ts_utc) , open, high, low, close from candles_1m where market=? order by ts_utc', (symbol,)).fetchall()
    con.close()
    d = {int(r[0]): (r[1], r[2], r[3], r[4]) for r in rows if int(r[0]) <= SNAP_EPOCH}
    cache[symbol] = d
    return d


def us_sym_bars(symbol, db=US_DB, cache=_US_CACHE):
    if symbol in cache:
        return cache[symbol]
    con = sqlite3.connect('file:' + db + '?mode=ro', uri=True)
    con.execute('PRAGMA query_only=ON')
    rows = con.execute('select ts_utc, open, high, low, close from candles_1m where symbol=? order by ts_utc', (symbol,)).fetchall()
    con.close()
    d = {int(r[0]): (r[1], r[2], r[3], r[4]) for r in rows if int(r[0]) <= SNAP_EPOCH}
    cache[symbol] = d
    return d


def bars_between(bars, t0, t1):
    """(t0, t1] 구간의 정렬된 봉 리스트"""
    return [(ts,) + bars[ts] for ts in sorted(bars) if t0 < ts <= t1]


def kst_day(epoch):
    """KST 날짜 문자열"""
    import datetime
    return datetime.datetime.fromtimestamp(epoch, datetime.timezone(datetime.timedelta(hours=9))).strftime('%Y-%m-%d')


def kst_hour(epoch):
    import datetime
    return datetime.datetime.fromtimestamp(epoch, datetime.timezone(datetime.timedelta(hours=9))).hour


def load_gen3():
    d = json.load(open(f'{SNAP}/forward_trades_gen3.json'))
    return d


def jdump(obj, name):
    p = f'{DIR}/out/{name}'
    json.dump(obj, open(p, 'w'), ensure_ascii=False, indent=1)
    return p
