#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p70_ops_apply/up_rotation_dryrun.py — UP prod 연결 후 순환 '준비'만 확인한다(쓰기 0).

production_connected.run(stage='next') 이 고르는 시장·단계를 **같은 함수로** 계산하되
DB 는 mode=ro 로만 열고 어떤 행도 쓰지 않는다. UP 의 다음 회차가 실제로 배정되는지,
KR·US 순환이 깨지지 않는지, 각 시장의 next_stage 를 함께 남긴다.
"""
import json
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
LEDGER = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"

import production_connected as PC  # noqa: E402

c = PC._ro(str(LEDGER))
try:
    st = PC.get_state(c, "GLOBAL")
    pm = tuple(m for m in (st.get("prod_markets") or ["KR", "US"]) if m in PC.MARKETS)
    order = st.get("market_cursor") or pm[0]
    market = order if order in pm else pm[0]
    stage = PC.next_stage(c, market)
    after = pm[(pm.index(market) + 1) % len(pm)] if market in pm else pm[0]
    seq = [pm[(pm.index(after) + i) % len(pm)] for i in range(len(pm))]
    per = {}
    for m in PC.MARKETS:
        per[m] = dict(next_stage=PC.next_stage(c, m),
                      last_scan_at=(PC.get_state(c, m).get("last_scan_at")),
                      in_prod=bool(m in pm))
    out = dict(prod_markets_row=st.get("prod_markets"), prod_markets_effective=list(pm),
               market_cursor=order, next_run_market=market, next_run_stage=stage,
               next_cursor_after_this_run=after, cycle_from_here=seq,
               up_in_rotation=bool("UP" in pm), per_market=per)
    print(json.dumps(out, ensure_ascii=False, indent=1))
finally:
    c.close()
