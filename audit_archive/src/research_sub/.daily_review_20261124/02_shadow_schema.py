import sqlite3, json, os
WS='<WORKSPACE>'
for p in [f'{WS}/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db',
          f'{WS}/scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db']:
    print('=====', p, round(os.path.getsize(p)/1024,1),'KB')
    con=sqlite3.connect(f'file:{p}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
    for name,sql in con.execute("select name,sql from sqlite_master where type='table'"):
        n=con.execute(f'select count(*) from "{name}"').fetchone()[0]
        print(f'-- {name} rows={n}')
        print('   ', (sql or '').replace('\n',' ')[:600])
    con.close()
