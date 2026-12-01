
import json, os, sqlite3, sys, time
n = int(sys.argv[1]); path = sys.argv[2]; mode = sys.argv[3]

def peak_kb():
    for line in open("/proc/self/status"):
        if line.startswith("VmHWM"):
            return int(line.split()[1])
    return None

def rss_kb():
    for line in open("/proc/self/status"):
        if line.startswith("VmRSS"):
            return int(line.split()[1])
    return None

out = dict(mode=mode, n=n, tmpdir=os.environ.get("TMPDIR"), base_peak_kb=None, peak_kb=None)
t0 = time.time()
c = sqlite3.connect(path)
c.execute("PRAGMA journal_mode=OFF")
c.execute("PRAGMA synchronous=OFF")
c.execute("PRAGMA temp_store=%s" % ("MEMORY" if mode == "memory" else "FILE"))
c.execute("PRAGMA cache_size=-64")           # 64KB — 정렬이 반드시 외부로 넘어가게 한다
c.execute("create table if not exists t(a integer, b integer, c text)")
c.execute("delete from t")
c.executemany("insert into t values(?,?,?)",
              ((i, (i * 7919) % 100003, "x" * 40) for i in range(n)))
c.commit()
out["base_peak_kb"] = peak_kb(); out["base_rss_kb"] = rss_kb()
try:
    # 정렬 + 그룹 — 임시 B-tree/정렬 파일이 필요하다
    rows = c.execute("select count(*) from (select a from t order by b, c)").fetchone()[0]
    g = c.execute("select b % 97, count(*), sum(a) from t group by 1 order by 2 desc").fetchall()
    out.update(ok=True, rows=rows, groups=len(g))
except sqlite3.Error as e:
    out.update(ok=False, error="%s: %s" % (type(e).__name__, str(e)[:160]),
               errorcode=getattr(e, "sqlite_errorcode", None),
               errorname=getattr(e, "sqlite_errorname", None))
finally:
    out["peak_kb"] = peak_kb(); out["end_rss_kb"] = rss_kb()
    out["sec"] = round(time.time() - t0, 3)
print(json.dumps(out))
