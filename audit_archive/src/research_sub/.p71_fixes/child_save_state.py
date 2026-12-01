#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P1-B 장애주입 자식 프로세스 — save_state 도중 SIGKILL 로 스스로 종료한다(시험 전용)."""
import sys
from pathlib import Path

import numpy as np

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_state as S      # noqa: E402

mk, stage, after = sys.argv[1], sys.argv[2], int(sys.argv[3])
B, S_ = 40, 12
st = {"meta": {"market": mk, "b0": 5_981_000, "B": B,
               "symbols": [f"SYM{i:02d}" for i in range(S_)], "n_symbols": S_,
               "last_data_bin": B - 3, "n_backfills": 4}}
for k in S.STATE_KEYS:
    st[k] = np.full((S_, B), 4.0, np.float32)
S.save_state(mk, st, fault_stage=stage, fault_after=(None if after < 0 else after))
print("child finished without fault")
