import sys, sqlite3, hashlib, datetime
sys.path.insert(0,'<WORKSPACE>/research')
import auto_researcher as AR
L="<WORKSPACE>/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
GEN="panel/1.0.0@2026-11-20T08:46:13"
c=AR.connect(L)
n_panel=c.execute("select count(*) from research_panel where market='UP'").fetchone()[0]
n_arch=c.execute("select count(*) from research_panel_archive where gen=? and market='UP'",(GEN,)).fetchone()[0]
assert n_panel==n_arch, (n_panel,n_arch)
mn,_mx=AR.watermarks(AR.op_conn('UP'),'UP')
lo=int(mn)-60
prev=int(AR.meta_get(c,'UP','panel_generation',1) or 1)
c.execute("BEGIN IMMEDIATE")
c.execute("delete from research_panel where market='UP'")
AR.set_ckpt(c,'UP','panel',lo,0,hashlib.sha1(("repanel|"+AR.now_s()).encode()).hexdigest()[:16])
AR.meta_set(c,'UP','panel_generation',prev+1)
AR.meta_set(c,'UP','panel_archived_gen',GEN)
AR.meta_set(c,'UP','panel_repanel_at',AR.now_s())
AR.meta_set(c,'UP','panel_repanel_from',"db:%d"%lo)
c.commit()
print("panel cleared",n_panel,"archived",n_arch,"gen",prev+1,"ckpt",lo)
c.close()
