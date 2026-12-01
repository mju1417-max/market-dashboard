#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P1-A 동시 실행 시험 자식 — 같은 예측 2건을 5회 등록한다(경합 중복 검증)."""
import sys
import time
from pathlib import Path

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402
import p71_ledger_ext as EX         # noqa: E402
from test_p1a_history_dedup import pred_row   # noqa: E402

db = sys.argv[1]
con = C.db_open(db)
pids = [EX.canonical_pred_id("UP", s, 1_795_000_000, "p70-mm-UP-purged-v1") for s in ("KRW-BTC", "KRW-ETH")]
rows = [pred_row(pids[0], sym="KRW-BTC"), pred_row(pids[1], sym="KRW-ETH")]
now = int(time.time())
for i in range(5):
    EX.register_predictions(con, rows, list(C.HORIZON_KEYS), f"c{now}-{i}", now + i)
con.close()
print("ok")
