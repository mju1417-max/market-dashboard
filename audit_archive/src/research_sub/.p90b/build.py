#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""90차 04시연계 감사 — 원장 병합·특징 (읽기 전용)."""
import json, os, pandas as pd
from datetime import timezone, timedelta
KST=timezone(timedelta(hours=9))
RO="ro"
g3=json.load(open(f"{RO}/forward_trades_gen3.json"))
rows={t["id"]:dict(t,store="live") for t in g3.get("closed",[])}
n=0
for line in open(f"{RO}/forward_trades_closed_archive.jsonl"):
    line=line.strip()
    if not line: continue
    o=json.loads(line); n+=1
    if o["id"] not in rows: rows[o["id"]]=dict(o,store="archive")
zv=json.load(open(f"{RO}/forward_trades_zvol.json"))
g2=json.load(open(f"{RO}/forward_trades_gen2.json"))
recs=[]
for t in rows.values():
    if t.get("status")=="closed" and t.get("pnl_pct") is not None: recs.append(dict(t,book="GEN3"))
for t in zv.get("closed",[]):
    if t.get("status")=="closed" and t.get("pnl_pct") is not None: recs.append(dict(t,book="ZVOL"))
df=pd.DataFrame(recs)
df["num"]=df.id.str.extract(r"-(\d+)$")[0].astype(int)
df["win"]=df.pnl_pct>0
df["entry_epoch"]=pd.to_numeric(df.entry_ts_epoch,errors="coerce")
df["exit_epoch"]=pd.to_numeric(df.exit_ts_epoch,errors="coerce")
df["gap_pct"]=(df.entry_price.astype(float)/df.signal_bar_close.astype(float)-1)*100
df["ret60"]=df.metrics.map(lambda m: m.get("ret_60m_pct") if isinstance(m,dict) else None)
df["turnover60"]=df.metrics.map(lambda m: m.get("turnover_60m_krw") if isinstance(m,dict) else None)
df["intraday_pos"]=df.metrics.map(lambda m: m.get("intraday_pos") if isinstance(m,dict) else None)
df["day_range"]=df.metrics.map(lambda m: m.get("day_range_pct") if isinstance(m,dict) else None)
df["exit_kst"]=pd.to_datetime(df.exit_epoch,unit="s",utc=True).dt.tz_convert(KST)
df["entry_kst"]=pd.to_datetime(df.entry_epoch,unit="s",utc=True).dt.tz_convert(KST)
df["settled_ts"]=pd.to_datetime(df.settled_at.astype(str),format="mixed",errors="coerce")
if df.settled_ts.dt.tz is None:
    df["settled_ts"]=df.settled_ts.dt.tz_localize(KST,ambiguous="NaT",nonexistent="NaT")
df["settled_eff"]=df.settled_ts.fillna(df.exit_kst)
df.to_pickle("trades.pkl")
print("GEN3 closed:",int((df.book=='GEN3').sum()),"ZVOL:",int((df.book=='ZVOL').sum()),"total:",len(df))
print("max num GEN3:",int(df[df.book=='GEN3'].num.max()),"ZVOL:",int(df[df.book=='ZVOL'].num.max()))
print("gen3 stats:",{k:v for k,v in g3.get('stats',{}).items() if k in ('signals','entries','closed','wins','losses','no_fill')})
print("zvol stats:",{k:v for k,v in zv.get('stats',{}).items() if k in ('signals','entries','closed','wins','losses','no_fill')})
print("gen2:",{k:v for k,v in g2.get('stats',{}).items() if k in ('signals','entries','closed','wins','losses','no_fill')}, "keys", list(g2)[:8])
print("archive lines:",n)
print("last_run gen3:",g3.get('last_run_at'),"zvol:",zv.get('last_run_at'),"gen2:",g2.get('last_run_at'))
