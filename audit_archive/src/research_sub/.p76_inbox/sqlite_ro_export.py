#!/usr/bin/env python3
"""Read-only market-specific 1m OHLCV adapter from Pickle collector DB.
Index-friendly per-symbol SQL, no PRAGMA schema modifications. Never claims receipt proof.
"""
from __future__ import annotations
import argparse,csv,datetime as dt,hashlib,json,sqlite3
from collections import Counter
from pathlib import Path
from urllib.parse import quote

MARKETS={'UP':('market',True),'KR':('symbol',False),'US':('symbol',False)}

def parse_utc(x):
    d=dt.datetime.fromisoformat(x.replace('Z','+00:00'))
    if d.tzinfo is None: raise ValueError('UTC offset required')
    return d.astimezone(dt.timezone.utc)

def export(db,out,market,start,end,limit_symbols=None):
    if market not in MARKETS: raise ValueError('market must be UP/KR/US')
    start_dt,end_dt=parse_utc(start),parse_utc(end)
    if end_dt<=start_dt:raise ValueError('invalid time range')
    key,text_ts=MARKETS[market]
    path=Path(db).resolve(strict=True)
    uri='file:'+quote(str(path),safe='/')+'?mode=ro'
    conn=sqlite3.connect(uri,uri=True,timeout=20)
    conn.execute('pragma query_only=ON')
    cols={x[1] for x in conn.execute('pragma table_info(candles_1m)')}
    needed={key,'ts_utc','open','high','low','close','volume'}
    if not needed.issubset(cols):
        conn.close();raise ValueError('missing collector columns: '+str(sorted(needed-cols)))
    symbols=[r[0] for r in conn.execute(f'SELECT DISTINCT {key} FROM candles_1m ORDER BY {key}')]
    sample=conn.execute('SELECT ts_utc FROM candles_1m LIMIT 1').fetchone() if text_ts else None
    separator=' ' if text_ts and sample and ' ' in str(sample[0]) and 'T' not in str(sample[0]) else 'T'
    time_fmt='%Y-%m-%d'+separator+'%H:%M:%S'
    t0,t1=(start_dt.strftime(time_fmt),end_dt.strftime(time_fmt)) if text_ts else (int(start_dt.timestamp()),int(end_dt.timestamp()))
    if limit_symbols is not None:
        if limit_symbols<1:raise ValueError('limit_symbols must be positive')
        symbols=symbols[:limit_symbols]
    target=Path(out);target.parent.mkdir(parents=True,exist_ok=True)
    tmp=target.with_suffix(target.suffix+'.tmp'); n=0;with_rows=0; counter=Counter(); first=None;last=None
    try:
        with tmp.open('w',newline='',encoding='utf-8') as f:
            w=csv.writer(f);w.writerow(['symbol','ts','open','high','low','close','volume'])
            for sym in symbols:
                q=f'SELECT ts_utc,open,high,low,close,volume FROM candles_1m WHERE {key}=? AND ts_utc>=? AND ts_utc<? ORDER BY ts_utc'
                cur=conn.execute(q,(sym,t0,t1)); got=0
                for ts,op,hi,lo,cl,vol in cur:
                    if text_ts:
                        # UP text `ts_utc` known UTC, normalize to integer UTC without system local TZ dependence.
                        value=dt.datetime.fromisoformat(str(ts).replace('Z','+00:00'))
                        if value.tzinfo is None:value=value.replace(tzinfo=dt.timezone.utc)
                        ep=int(value.timestamp())
                    else:ep=int(ts)
                    w.writerow([sym,ep,op,hi,lo,cl,vol]);got+=1;n+=1
                    first=ep if first is None else min(first,ep);last=ep if last is None else max(last,ep)
                if got:with_rows+=1;counter[sym]=got
        tmp.replace(target)
    finally:
        conn.close()
        if tmp.exists(): tmp.unlink()
    sh=hashlib.sha256()
    with target.open('rb') as r:
        for chunk in iter(lambda:r.read(1024*1024),b''): sh.update(chunk)
    file_sha=sh.hexdigest()
    return {'market':market,'db_path':str(path),'csv_path':str(target),'source_table':'candles_1m',
            'start_utc':start_dt.isoformat(),'end_utc':end_dt.isoformat(),'db_text_separator':separator if text_ts else None,
            'symbols_in_db':len(symbols),'symbols_with_rows':with_rows,'rows':n,
            'first_utc_epoch':first,'last_utc_epoch':last,'csv_sha256':file_sha,
            'coverage':'Historical DB snapshot, includes delayed/backfilled bars; not live receipt evidence',
            'full_universe':limit_symbols is None,'row_counts_by_symbol':dict(counter)}

def main():
    p=argparse.ArgumentParser();p.add_argument('--db',required=True);p.add_argument('--market',required=True,choices=MARKETS)
    p.add_argument('--start-utc',required=True);p.add_argument('--end-utc',required=True)
    p.add_argument('--out',required=True);p.add_argument('--manifest',required=True);p.add_argument('--limit-symbols',type=int)
    a=p.parse_args();j=export(a.db,a.out,a.market,a.start_utc,a.end_utc,a.limit_symbols)
    Path(a.manifest).write_text(json.dumps(j,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps({k:j[k] for k in ('market','rows','symbols_with_rows','csv_sha256')},ensure_ascii=False))
if __name__=='__main__':main()
