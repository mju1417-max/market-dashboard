
import json, os, sqlite3, sys, time
db = os.environ["P56_STUB_DB"]; marker = os.environ["P56_STUB_MARKER"]
sleep_s = float(os.environ.get("P56_STUB_SLEEP", "0.35"))
echo = os.environ.get("P56_STUB_ECHO")
t0 = time.time()
time.sleep(sleep_s)
locked, err = False, None
try:
    con = sqlite3.connect(db, timeout=0.0)
    try:
        con.execute("insert into t(marker,pid,t0,t1) values(?,?,?,?)", (marker, os.getpid(), t0, time.time()))
        con.commit()
    finally:
        con.close()
except sqlite3.OperationalError as e:
    locked, err = True, str(e)[:80]
row = dict(marker=marker, pid=os.getpid(), t0=t0, t1=time.time(), db_locked=locked, err=err)
if echo:
    with open(echo, "a", encoding="utf-8") as f:
        f.write(json.dumps(row) + "\n")
print(json.dumps(row))
