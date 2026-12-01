import json, os
WS='<WORKSPACE>/scheduled-actions'
files = {
 'KR_S16': f'{WS}/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json',
 'KR_VCP': f'{WS}/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json',
 'US_GEN16': f'{WS}/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json',
 'US_WAVE': f'{WS}/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave.json',
}
res={}
for k,p in files.items():
    d=json.load(open(p))
    def n(x): 
        try: return len(x)
        except Exception: return x
    rec = dict(
        track=d.get('track'), started=d.get('forward_started_at') or d.get('forward_started_date'),
        last_run=d.get('last_run_at'), run_count=d.get('run_count'),
        n_pending=n(d.get('pending')), n_open=n(d.get('open')), n_closed=n(d.get('closed')),
        n_signals=n(d.get('signals')), signals_total=d.get('signals_total'),
        n_expired=n(d.get('expired')),
        stats=d.get('stats'), last_status=d.get('last_status'),
        signal_dates=(d.get('signal_dates') if not isinstance(d.get('signal_dates'),list) else len(d['signal_dates'])),
    )
    res[k]=rec
    print('=====',k)
    print(json.dumps(rec, ensure_ascii=False, default=str)[:2500])
    # sample closed trade
    cl=d.get('closed') or []
    if isinstance(cl,list) and cl: print(' closed sample:', json.dumps(cl[-1],ensure_ascii=False)[:600])
    op=d.get('open') or []
    if isinstance(op,list) and op: print(' open sample:', json.dumps(op[-1],ensure_ascii=False)[:600])
    pe=d.get('pending') or []
    if isinstance(pe,list) and pe: print(' pending sample:', json.dumps(pe[-1],ensure_ascii=False)[:400])
json.dump(res, open('<WORKSPACE>/research/.daily_review_20261124/forward_ledgers.json','w'), ensure_ascii=False, indent=1, default=str)
