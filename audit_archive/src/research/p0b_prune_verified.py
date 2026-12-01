#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""27차 P0-B: 검증된 샤드만 활성 표에서 프루닝한다(재빌드 없음).

`sparse_shards.py --archive --apply` 는 계획된 날짜를 **다시 빌드**한다. 이미 15:57~16:07 에
빌드·검증이 끝난 11개 샤드가 있으므로, 여기서는 `prune_range()` 만 직접 호출한다.
prune_range 는 지우기 직전에 샤드 내용해시를 다시 확인하고, 불일치면 아무것도 지우지 않는다.
"""
import json
import sys
import time
from pathlib import Path

R = Path("<WORKSPACE>/research")
sys.path.insert(0, str(R))
import sparse_shards as SH  # noqa: E402

keep_days = int(sys.argv[1]) if len(sys.argv) > 1 else 2
out_path = Path(sys.argv[2]) if len(sys.argv) > 2 else R / "p0b_prune_20261120.json"

c = SH.connect_active(ro=True)
before_rows = c.execute("select count(*) from pg_panel").fetchone()[0]
lo, hi = c.execute("select min(minute_ts), max(minute_ts) from pg_panel").fetchone()
before_digest = SH.range_digest(c, "pg_panel", lo, hi + 1)
cat = {r["t_start"]: r for r in SH.catalog(c, ("verified",))}
c.close()

plan = SH.plan(keep_days)
res = []
for p in plan:
    row = cat.get(p["t_start"])
    if not row:
        res.append(dict(day=p["day"], pruned=False, reason="no_verified_shard"))
        continue
    r = SH.prune_range(p["t_start"], p["t_end"], row["shard"])
    res.append(dict(day=p["day"], **r))

c = SH.connect_active(ro=True)
after_rows = c.execute("select count(*) from pg_panel").fetchone()[0]
c.close()

panel = SH.open_panel(readonly=True)
prows = panel.execute("select count(*) from panel_all").fetchone()[0]
lo2, hi2 = panel.execute("select min(minute_ts), max(minute_ts) from panel_all").fetchone()
pdigest = SH.range_digest(panel, "panel_all", lo2, hi2 + 1)
panel.close()

doc = dict(
    at=time.strftime("%Y-%m-%d %H:%M:%S"), keep_days=keep_days,
    before=dict(active_rows=before_rows, digest=before_digest[1], range=[lo, hi]),
    pruned=res,
    after=dict(active_rows=after_rows, panel_rows=prows, panel_digest=pdigest[1],
               panel_range=[lo2, hi2]),
    identical_panel=(prows == before_rows and pdigest[1] == before_digest[1]),
)
out_path.write_text(json.dumps(doc, ensure_ascii=False, indent=1))
print(json.dumps(dict(out=str(out_path), before_rows=before_rows, after_active=after_rows,
                      panel_rows=prows, identical=doc["identical_panel"],
                      pruned=[(r.get("day"), r.get("rows_deleted")) for r in res]),
                 ensure_ascii=False, default=str))
