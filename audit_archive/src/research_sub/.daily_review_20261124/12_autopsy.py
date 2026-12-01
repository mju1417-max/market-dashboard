import sqlite3, json, datetime
WS='<WORKSPACE>'
KST=datetime.timezone(datetime.timedelta(hours=9))
def ts2kst(e):
    return datetime.datetime.fromtimestamp(int(e), KST).strftime('%Y-%m-%d %H:%M')
p=f'{WS}/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db'
con=sqlite3.connect(f'file:{p}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
targets=['KRW-USDS','KRW-SKY','KRW-CARDS','KRW-SANC','KRW-EGLD','OTLY','ENVXW','CRWV','PMVP','CAPR','335870.KQ','355690.KQ','078590.KQ','090710.KQ','276730.KQ']
for s in targets:
    rows=list(con.execute("select sig_id,status,gate,origin,late_sec,bar_confirm_ts,calc_done_ts,actionable,actionable_reason from signals where symbol=? order by bar_confirm_ts",(s,)))
    print('==',s, len(rows))
    for r in rows[:8]:
        print('   ', r[1], r[2], 'origin',r[3], 'late',r[4], 'bconf',ts2kst(r[5]) if r[5] else None, 'calc',ts2kst(r[6]) if r[6] else None, 'act',r[7], r[8])
con.close()
