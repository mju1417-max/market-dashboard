"""Research-only durable event journal. No transport or production paths.
Persist exact message membership before external send; uncertain delivery requires reconciliation.
Caller owns explicit baseline and source coverage, payload rendering, and provider acknowledgement.
"""
import sqlite3, json, hashlib, uuid
from datetime import datetime
from contextlib import contextmanager

SCHEMA='''CREATE TABLE IF NOT EXISTS scope(market TEXT,track TEXT,epoch TEXT,PRIMARY KEY(market,track,epoch));
CREATE TABLE IF NOT EXISTS events(key TEXT PRIMARY KEY, market TEXT NOT NULL,track TEXT NOT NULL,epoch TEXT NOT NULL,kind TEXT NOT NULL,trade_id TEXT NOT NULL,at TEXT NOT NULL,body TEXT NOT NULL,state TEXT NOT NULL CHECK(state IN ('baseline','pending','inflight','accepted','uncertain','absorbed','filtered')),batch TEXT,evidence TEXT);
CREATE TABLE IF NOT EXISTS corrections(key TEXT, body TEXT, PRIMARY KEY(key,body));
CREATE TABLE IF NOT EXISTS batches(id TEXT PRIMARY KEY,payload TEXT NOT NULL,state TEXT NOT NULL CHECK(state IN ('inflight','accepted','rejected','uncertain')),evidence TEXT);
CREATE TABLE IF NOT EXISTS membership(batch TEXT,key TEXT,PRIMARY KEY(batch,key),FOREIGN KEY(batch) REFERENCES batches(id),FOREIGN KEY(key) REFERENCES events(key));
CREATE INDEX IF NOT EXISTS pending ON events(state,at,key);'''

def canon(x): return json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False)
def nonempty(x):
    if not isinstance(x,str) or not x.strip(): raise ValueError('nonempty string required')
    return x

def normalized(e):
    s=tuple(nonempty(e[k]) for k in ('market','track','epoch'))
    kind=e['kind']; tid=nonempty(e['trade_id'])
    if kind not in ('open','close'): raise ValueError('event kind')
    at=datetime.fromisoformat(nonempty(e['at']))
    if at.utcoffset() is None: raise ValueError('offset required')
    from datetime import timezone
    at=at.astimezone(timezone.utc).isoformat(timespec='microseconds')
    key=canon([*s,tid,kind]); body=canon(dict(e,at=at))
    return key,s,kind,tid,at,body

class Journal:
    def __init__(self,path):
        self.db=sqlite3.connect(path,timeout=5,isolation_level=None)
        self.db.execute('PRAGMA foreign_keys=ON'); self.db.executescript(SCHEMA)
    def close(self): self.db.close()
    @contextmanager
    def tx(self):
        self.db.execute('BEGIN IMMEDIATE')
        try: yield; self.db.execute('COMMIT')
        except BaseException: self.db.execute('ROLLBACK'); raise
    def ingest(self,scope,events,*,baseline=False):
        scope=tuple(nonempty(x) for x in scope)
        if len(scope)!=3: raise ValueError('scope')
        rows=[normalized(e) for e in events]
        if any(r[1]!=scope for r in rows): raise ValueError('wrong scope')
        with self.tx():
            exists=self.db.execute('SELECT 1 FROM scope WHERE market=? AND track=? AND epoch=?',scope).fetchone()
            if bool(exists)==bool(baseline): raise ValueError('explicit first baseline only; unknown epoch must be reviewed')
            if baseline: self.db.execute('INSERT INTO scope VALUES(?,?,?)',scope)
            counts={'new':0,'duplicate':0,'correction':0}
            for key,s,kind,tid,at,body in rows:
                prior=self.db.execute('SELECT body FROM events WHERE key=?',(key,)).fetchone()
                if prior:
                    if prior[0]!=body:
                        self.db.execute('INSERT OR IGNORE INTO corrections VALUES(?,?)',(key,body));counts['correction']+=1
                    else: counts['duplicate']+=1
                else:
                    self.db.execute('INSERT INTO events VALUES(?,?,?,?,?,?,?,?,?,?,?)',(key,*s,kind,tid,at,body,'baseline' if baseline else 'pending',None,None));counts['new']+=1
            return counts
    def pending(self,limit=100):
        if type(limit) is not int or limit<1: raise ValueError('limit')
        return [(k,json.loads(b)) for k,b in self.db.execute("SELECT key,body FROM events WHERE state='pending' ORDER BY at,key LIMIT ?",(limit,))]
    def claim(self,keys,payload):
        # Caller must render precisely these keys. Store payload unchanged for reconciliation.
        keys=list(keys); nonempty(payload)
        if not keys or len(set(keys))!=len(keys): raise ValueError('membership')
        if len(payload.encode('utf-16-le'))//2>3900: raise ValueError('message length')
        bid=uuid.uuid4().hex
        with self.tx():
            for k in keys:
                if self.db.execute('SELECT state FROM events WHERE key=?',(k,)).fetchone()!=('pending',): raise ValueError('not pending')
            self.db.execute('INSERT INTO batches VALUES(?,?,?,NULL)',(bid,payload,'inflight'))
            for k in keys:
                self.db.execute('INSERT INTO membership VALUES(?,?)',(bid,k))
                self.db.execute("UPDATE events SET state='inflight',batch=? WHERE key=?",(bid,k))
        return bid
    def resolve(self,bid,result,evidence):
        nonempty(evidence)
        if result not in ('accepted','rejected','uncertain'): raise ValueError('result')
        with self.tx():
            row=self.db.execute('SELECT state FROM batches WHERE id=?',(bid,)).fetchone()
            if row is None or row[0] not in ('inflight','uncertain'): raise ValueError('batch already resolved or unknown')
            self.db.execute('UPDATE batches SET state=?,evidence=? WHERE id=?',(result,evidence,bid))
            state='pending' if result=='rejected' else result
            self.db.execute('UPDATE events SET state=?,evidence=? WHERE batch=?',(state,evidence,bid))
    def recover(self):
        # Only after confirming previous sender is stopped. No automatic resend of ambiguous batches.
        with self.tx():
            self.db.execute("UPDATE batches SET state='uncertain',evidence='restart: delivery unknown' WHERE state='inflight'")
            self.db.execute("UPDATE events SET state='uncertain',evidence='restart: delivery unknown' WHERE state='inflight'")
    def account(self,keys,kind,evidence):
        if kind not in ('absorbed','filtered'): raise ValueError('accounting kind')
        nonempty(evidence);keys=list(keys)
        if not keys or len(set(keys))!=len(keys): raise ValueError('keys')
        with self.tx():
            for k in keys:
                if self.db.execute("UPDATE events SET state=?,evidence=? WHERE key=? AND state='pending'",(kind,evidence,k)).rowcount!=1: raise ValueError('not pending')
    def counts(self): return dict(self.db.execute('SELECT state,count(*) FROM events GROUP BY state'))
