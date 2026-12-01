
import json, os, sqlite3, sys, time
db = os.environ["P56_STUB_DB"]; marker = os.environ["P56_STUB_MARKER"]
sleep_s = float(os.environ.get("P56_STUB_SLEEP", "0.45"))
echo = os.environ.get("P56_STUB_ECHO")
t0 = time.time()
sys.stderr.write("STUB-LOG start %s pid=%d t0=%.4f\n" % (marker, os.getpid(), t0))
time.sleep(sleep_s)
locked, err = False, None
try:
    con = sqlite3.connect(db, timeout=0.0)      # 즉시 시도: 경합이 있으면 바로 locked
    try:
        con.execute("insert into t(marker,pid,t0,t1) values(?,?,?,?)", (marker, os.getpid(), t0, time.time()))
        con.commit()
    finally:
        con.close()
except sqlite3.OperationalError as e:
    locked, err = True, str(e)[:80]
t1 = time.time()
row = dict(marker=marker, pid=os.getpid(), t0=t0, t1=t1, db_locked=locked, err=err)
sys.stderr.write("STUB-LOG end %s pid=%d t1=%.4f locked=%s\n" % (marker, os.getpid(), t1, locked))
if echo:
    with open(echo, "a", encoding="utf-8") as f:
        f.write(json.dumps(row) + "\n")
print(json.dumps(row))
