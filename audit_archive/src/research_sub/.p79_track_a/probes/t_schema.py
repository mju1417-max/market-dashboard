import sqlite3, os, time
for m, p in (("UP", "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"),
             ("KR", "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"),
             ("US", "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db")):
    con = sqlite3.connect(f"file:<WORKSPACE>/{p}?mode=ro", uri=True)
    con.execute("PRAGMA query_only=ON")
    sql = con.execute("select sql from sqlite_master where name='candles_1m' and type='table'").fetchone()[0]
    idx = con.execute("select name,sql from sqlite_master where type='index'").fetchall()
    print("==", m)
    print(sql)
    for n, s in idx:
        print("  IDX", n, s)
    print("  journal", con.execute("pragma journal_mode").fetchone())
    con.close()
