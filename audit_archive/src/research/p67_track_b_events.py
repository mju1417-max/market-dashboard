#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_b_events.py — 제67차 트랙B 사건 원장(전 구간 C1 NEW + 지연체결 라벨).

경계: 패널·원자료·p66 원장은 읽기 전용. 쓰기는 `research/.p67_track_b/`에만.

산출
  `.p67_track_b/events_all.json`      — DEV/VAL/OOS/RETRO 사건 + 지연체결 반영 라벨
  `.p67_track_b/events_build_meta.json` — 구성 요약(해시·규칙·건수)

CLI
  python3 research/p67_track_b_events.py
"""
from __future__ import annotations

import hashlib
import json

import numpy as np

import p67_track_b_common as P


def main():
    S = P.load_panel(feats=True)
    ev = P.events_all(S)
    delayed = P.resolve_delayed_fills(ev)
    meta = {
        "built_kst": P.now_kst(),
        "rule": {"event": "C1_p5_72h NEW · 360분 쿨다운 · 점수>=0.861486(VAL p95, p65 고정)",
                 "entry": "결정 직후 첫 거래 5분봉 시가 · 체결공백은 지연체결(최대 60분 대기 후 취소)",
                 "cost": "종목별 base bps(왕복) — net% = 수익률% − bps/100"},
        "counts": {sp: {"events": len(ev[sp]),
                        "filled_at_entry": len([x for x in ev[sp] if x.get("fill_status") is None]),
                        "delayed_filled": len([x for x in ev[sp] if x.get("fill_status") == "DELAYED"]),
                        "cancelled_unfilled": len([x for x in ev[sp] if not x["fill_ok"]]),
                        "pend24": sum(1 for x in ev[sp] if x["pend24"]),
                        "pend72": sum(1 for x in ev[sp] if x["pend72"])}
                   for sp in P.SPLITS},
        "delayed": delayed,
        "panel_rows": int(S["market"].size),
        "score_cut": P.CUT,
    }
    P.jsave(P.OUT67 / "events_all.json", ev)
    P.jsave(P.OUT67 / "events_build_meta.json", meta)
    print(json.dumps({"stage": "events", "counts": meta["counts"], "delayed": delayed}, ensure_ascii=False))


if __name__ == "__main__":
    main()
