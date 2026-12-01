#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""87차: shadow_handoff 의 손절 기준을 전략 규칙(spec stop_pct)으로 정정 후 재채점.

· PENDING 13건: stop_pct 를 -2.0(UP_GEN3 규칙)로 정정(과거 최악 MAE -22.207% 는 손절선이 아니다).
· SCORED 3건(09:27 회차, 잘못된 손절선): PENDING 으로 되돌려 같은 규칙으로 재채점하고 사유를 남긴다.
"""
import json
import sqlite3
import sys
import time
from pathlib import Path

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
import rec_ledger as R
import rec_shadow_score as SS
import rec_lifecycle as L

DB = ROOT / "scheduled-actions" / "🚀-실시간-추천-발송-연결" / "state" / "rec_live.db"
now = int(time.time())
con = sqlite3.connect(DB)
con.execute("PRAGMA busy_timeout=20000")
scored_before = [dict(zip(("rec_id", "symbol", "max_pct", "min_pct", "end_pct", "hit_target",
                           "hit_stop", "stop_pct"), r)) for r in con.execute(
    "SELECT rec_id,symbol,max_pct,min_pct,end_pct,hit_target,hit_stop,stop_pct FROM shadow_handoff "
    "WHERE state='SCORED'")]
n_reset = con.execute(
    "UPDATE shadow_handoff SET state='PENDING', scored_at=NULL, max_pct=NULL, min_pct=NULL,"
    " end_pct=NULL, hit_target=NULL, hit_stop=NULL, n_bars=NULL, score_basis=NULL WHERE state='SCORED'"
).rowcount
n_stop = con.execute(
    "UPDATE shadow_handoff SET stop_pct=-2.0 WHERE scope='realtime' AND state='PENDING' "
    "AND strategy_version LIKE 'UP_GEN3%'").rowcount
con.commit()
bars = L.Bars()
res = SS.score_pass(con, bars=bars, now=now, limit=40)
for r in scored_before:
    con.execute("UPDATE shadow_handoff SET score_note=COALESCE(score_note,'')||? WHERE rec_id=?",
                (" · 손절 기준 정정(최초 채점 stop=-22.207%%=downside_risk_pct → 전략 규칙 -2.0%%)"
                 % () if True else "", r["rec_id"]))
con.commit()
rows = [dict(zip(("symbol", "stop_pct", "target_pct", "max_pct", "min_pct", "end_pct",
                  "hit_target", "hit_stop", "n_bars"), r)) for r in con.execute(
    "SELECT symbol,stop_pct,target_pct,max_pct,min_pct,end_pct,hit_target,hit_stop,n_bars "
    "FROM shadow_handoff WHERE state='SCORED' ORDER BY symbol")]
print(json.dumps(dict(reset=n_reset, stop_fixed=n_stop, pass_res=res, scored=rows,
                      scored_before=scored_before, summary=SS.summary(con)), ensure_ascii=False, indent=1))
con.close()
