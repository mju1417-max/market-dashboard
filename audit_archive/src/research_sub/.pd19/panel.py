"""공통 데이터 로더: 시장별 1분봉 패널 + 연속구간 분리."""
import sqlite3, numpy as np
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ET = timezone(timedelta(hours=-5))

DB = {
 "UP": ("<WORKSPACE>/research/history_data.db", "upbit_1m"),
 "KR": ("<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", "candles_1m"),
 "US": ("<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", "candles_1m"),
}

def connect(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    c.execute("pragma temp_store=MEMORY"); c.execute("pragma cache_size=-80000")
    return c

def load_market(mkt, since=None):
    """returns dict sym -> (ts int64 sec, o,h,l,c,v, tv float32/64)"""
    path, table = DB[mkt]
    c = connect(path)
    col = "market" if mkt == "UP" else "symbol"
    if mkt == "UP":
        q = f"select market,ts,open,high,low,close,volume,trade_value from upbit_1m order by market,ts"
    else:
        q = f"select {col},ts_utc,open,high,low,close,volume from candles_1m order by {col},ts_utc"
    out = {}
    cur = None; rows = []
    for r in c.execute(q):
        s = r[0]
        if s != cur:
            if cur is not None: out[cur] = _arr(rows)
            cur = s; rows = []
        rows.append(r[1:])
    if cur is not None: out[cur] = _arr(rows)
    c.close()
    return out

def _arr(rows):
    a = np.array(rows, dtype=np.float64)
    ts = a[:,0].astype(np.int64)
    o,h,l,cl,v = a[:,1],a[:,2],a[:,3],a[:,4],a[:,5]
    tv = a[:,6] if a.shape[1] > 6 else cl*v
    return dict(ts=ts,o=o,h=h,l=l,c=cl,v=v,tv=tv)

def segments(ts, maxgap=90):
    """연속 1분봉 구간 경계 인덱스 리스트 [(start,end_exclusive)]"""
    n = len(ts)
    if n == 0: return []
    br = np.where(np.diff(ts) > maxgap)[0]
    bounds = np.concatenate([[-1], br, [n-1]])
    return [(int(bounds[k]+1), int(bounds[k+1]+1)) for k in range(len(bounds)-1)]

def day_id(mkt, ts):
    """시장별 세션일 키"""
    if mkt == "KR":
        d = datetime.fromtimestamp(int(ts)+9*3600, timezone.utc)
    elif mkt == "US":
        d = datetime.fromtimestamp(int(ts)-5*3600, timezone.utc)
        # 세션일: 04:00 ET 이전은 전일 취급(프리마켓 04:00 시작)
        if d.hour < 4: d = d - timedelta(days=1)
    else:
        d = datetime.fromtimestamp(int(ts)+9*3600, timezone.utc)
    return d.strftime("%Y-%m-%d")

def tod_min(mkt, ts):
    if mkt == "US":
        d = datetime.fromtimestamp(int(ts)-5*3600, timezone.utc)
        return d.hour*60 + d.minute
    d = datetime.fromtimestamp(int(ts)+9*3600, timezone.utc)
    return d.hour*60 + d.minute

def session(mkt, ts):
    if mkt == "KR":
        m = tod_min(mkt, ts)
        return "reg" if 540 <= m <= 930 else "out"
    if mkt == "US":
        m = tod_min(mkt, ts)
        if 240 <= m < 570: return "pre"
        if 570 <= m <= 960: return "reg"
        if 960 < m <= 1200: return "aft"
        return "out"
    return "24h"
