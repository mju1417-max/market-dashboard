"""업비트 공개 WS 30단 사다리 수집기(연구 전용, 인증·주문 없음).

- 소켓 A: orderbook 300종목 → 최우선호가 + 매수/매도 각 15단 사다리(가격·잔량) + 총잔량
- 소켓 B: trade 300종목 → 체결가·수량·공격방향(ask_bid)·순번
- 기록: research/.p55_followup_b/live/{book|trade}_YYYYMMDD_HH.jsonl
- 운영 수집기·예약작업·예산·동결모델·실거래와 완전 분리. 쓰기 경로는 .p55_followup_b/ 하위뿐.

사용: python p55_b_ladder_capture.py --seconds 280 --tag L1
"""
import argparse
import asyncio
import datetime as dt
import json
import os
import time
import urllib.request

import websockets

KST = dt.timezone(dt.timedelta(hours=9))
ROOT = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(ROOT, 'live')
WS = 'wss://api.upbit.com/websocket/v1'
LEVELS = 5          # 저장할 사다리 단수(각 방향) — 깊이 총합은 전체 15단 합


def http_json(url):
    with urllib.request.urlopen(url, timeout=20) as r:
        return json.loads(r.read().decode())


def universe():
    mk = http_json('https://api.upbit.com/v1/market/all?isDetails=false')
    krw = [m['market'] for m in mk if m['market'].startswith('KRW-')]
    tk = []
    for i in range(0, len(krw), 100):
        tk += http_json('https://api.upbit.com/v1/ticker?markets=' + ','.join(krw[i:i + 100]))
    tv = {t['market']: t.get('acc_trade_price_24h') or 0.0 for t in tk}
    px = {t['market']: t.get('trade_price') for t in tk}
    return krw, tv, px


class Writer:
    def __init__(self, tag):
        os.makedirs(OUT, exist_ok=True)
        self.tag = tag
        self.fh = {}
        self.n = {'book': 0, 'trade': 0, 'bytes': 0}

    def _f(self, kind, now):
        key = kind + dt.datetime.fromtimestamp(now, KST).strftime('_%Y%m%d_%H')
        if key not in self.fh:
            self.fh[key] = open(os.path.join(OUT, key + '.jsonl'), 'a', buffering=1 << 20)
        return self.fh[key]

    def w(self, kind, rec, now):
        s = json.dumps(rec, separators=(',', ':'))
        f = self._f(kind, now)
        f.write(s + '\n')
        self.n[kind] += 1
        self.n['bytes'] += len(s) + 1

    def close(self):
        for f in self.fh.values():
            f.close()


def pack_book(m):
    units = m.get('orderbook_units') or []
    asks = [(float(u['ask_price']), float(u['ask_size'])) for u in units][:LEVELS]
    bids = [(float(u['bid_price']), float(u['bid_size'])) for u in units][:LEVELS]
    ask_krw = sum(p * s for p, s in asks)
    bid_krw = sum(p * s for p, s in bids)
    full_a = float(m.get('total_ask_size') or 0.0)
    full_b = float(m.get('total_bid_size') or 0.0)
    ba, bb = (asks[0][0] if asks else None), (bids[0][0] if bids else None)
    spr = ((ba - bb) / ((ba + bb) / 2) * 1e4) if (ba and bb) else None
    return {'c': m['code'], 'ex': m.get('timestamp'), 'ba': ba, 'bb': bb,
            'spr': round(spr, 3) if spr is not None else None,
            'as': [[p, s] for p, s in asks], 'bs': [[p, s] for p, s in bids],
            'ak': round(ask_krw, 1), 'bk': round(bid_krw, 1), 'ta': full_a, 'tb': full_b,
            'nl': len(units)}


async def run_book(codes, wr, stop):
    async with websockets.connect(WS, max_size=2 ** 23, ping_interval=60) as ws:
        await ws.send(json.dumps([{'ticket': 'p55b-ladder'},
                                 {'type': 'orderbook', 'codes': codes},
                                 {'format': 'DEFAULT'}]))
        while time.time() < stop:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=max(1.0, stop - time.time()))
            except asyncio.TimeoutError:
                break
            now = time.time()
            try:
                m = json.loads(raw)
            except Exception:  # noqa: BLE001
                continue
            if 'error' in m:
                wr.w('err', {'e': m}, now)
                continue
            if m.get('type') != 'orderbook':
                continue
            rec = pack_book(m)
            rec['t'] = int(now * 1000)
            wr.w('book', rec, now)


async def run_trade(codes, wr, stop):
    async with websockets.connect(WS, max_size=2 ** 23, ping_interval=60) as ws:
        await ws.send(json.dumps([{'ticket': 'p55b-trade'},
                                 {'type': 'trade', 'codes': codes},
                                 {'format': 'DEFAULT'}]))
        while time.time() < stop:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=max(1.0, stop - time.time()))
            except asyncio.TimeoutError:
                break
            now = time.time()
            try:
                m = json.loads(raw)
            except Exception:  # noqa: BLE001
                continue
            if 'error' in m:
                wr.w('err', {'e': m}, now)
                continue
            if m.get('type') != 'trade':
                continue
            wr.w('trade', {'t': int(now * 1000), 'c': m['code'], 'ts': m.get('trade_timestamp'),
                           'p': m.get('trade_price'), 'v': m.get('trade_volume'),
                           'ab': m.get('ask_bid'), 'seq': m.get('sequential_id')}, now)


async def main_async(seconds, tag):
    t0 = time.time()
    codes, tv, px = universe()
    wr = Writer(tag)
    stop = t0 + seconds
    meta = {'tag': tag, 'start_kst': dt.datetime.fromtimestamp(t0, KST).isoformat(),
            'planned_sec': seconds, 'codes': len(codes), 'levels_saved': LEVELS}
    with open(os.path.join(OUT, f'meta_{tag}.json'), 'w') as f:
        json.dump(meta, f, ensure_ascii=False, indent=1)
    with open(os.path.join(OUT, f'universe_{tag}.json'), 'w') as f:
        json.dump({'tv24': tv, 'px': px}, f)
    await asyncio.gather(run_book(codes, wr, stop), run_trade(codes, wr, stop))
    wr.close()
    meta.update(end_kst=dt.datetime.fromtimestamp(time.time(), KST).isoformat(),
                wall_sec=round(time.time() - t0, 1),
                n=dict(wr.n), book_per_sec=round(wr.n['book'] / max(1e-9, time.time() - t0), 1),
                trade_per_sec=round(wr.n['trade'] / max(1e-9, time.time() - t0), 1),
                kbps=round(wr.n['bytes'] / 1024 / max(1e-9, time.time() - t0), 1))
    with open(os.path.join(OUT, f'meta_{tag}.json'), 'w') as f:
        json.dump(meta, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: meta[k] for k in ('tag', 'start_kst', 'end_kst', 'wall_sec', 'n', 'book_per_sec', 'kbps')}, ensure_ascii=False))


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--seconds', type=float, default=280)
    ap.add_argument('--tag', default='L1')
    a = ap.parse_args()
    asyncio.run(main_async(a.seconds, a.tag))
