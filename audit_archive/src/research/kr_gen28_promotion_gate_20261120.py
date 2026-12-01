#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/kr_gen28_promotion_gate_20261120.py — gen 28 에 승격 게이트 메타데이터를 붙인다 (제31차 P0-7).

gen 28(한국, 2026-11-20 22:11 게시)은 OOS 순손익이 음수(ev -0.6132, 양수 거래일 0/3)인데도
그대로 정본 파일에 게시됐다. 규칙·수치는 **건드리지 않고**, `promotion` 블록만 더해
소비자(전진검증·알림·리포트)가 이 세대를 '승격된 전략'으로 쓰지 않게 한다.

사용: python3 research/kr_gen28_promotion_gate_20261120.py [--dry]
"""
from __future__ import annotations

import json
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
STATE = WS / "scheduled-actions" / "🇰🇷-한국장-일간-재탐색" / "state" / "evolved_rules_kr.json"
OUT = RES / "kr_gen28_promotion_gate_20261120.json"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RES))
import surge_stage as S  # noqa: E402


def atomic_write(path: Path, data: bytes):
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        import os
        os.fsync(fh.fileno())
    import os
    os.replace(tmp, path)


def main(argv=None):
    dry = "--dry" in (argv or sys.argv[1:])
    doc = json.loads(STATE.read_text(encoding="utf-8"))
    before_hash = S.sha_bytes(STATE.read_bytes())
    markets = doc.get("markets") or {}
    applied = {}
    for code, payload in markets.items():
        if not isinstance(payload, dict):
            continue
        promo = S.promotion_gate(payload)
        payload["promotion"] = promo
        applied[code] = dict(promoted=promo["promoted"], verdict=promo["verdict"],
                             oos_n=promo["oos_n"], oos_ev=promo["oos_ev"],
                             oos_pos_days=promo["oos_pos_days"], oos_days=promo["oos_days"],
                             reasons=promo["reasons"])
    any_promoted = any(v["promoted"] for v in applied.values())
    doc["promotion_gate"] = dict(
        version="p0_7_20261120",
        rule="OOS ev>0 · OOS 양수 거래일>=1 · OOS n>=30 — 하나라도 어긋나면 승격하지 않는다",
        generation=doc.get("generation"),
        promoted_any=any_promoted,
        by_market=applied,
        applied_at=datetime.now(KST).isoformat(timespec="seconds"),
        note=("규칙·수치는 그대로 두고 승격 판정만 메타데이터로 붙였다. promoted=false 세대는 후보로만 보존한다."))
    data = (json.dumps(doc, ensure_ascii=False, indent=2) + "\n").encode()
    if not dry:
        bak = STATE.with_name(STATE.name + ".bak_p31_pre_promotion")
        if not bak.exists():
            shutil.copy2(STATE, bak)
        atomic_write(STATE, data)
    after_hash = S.sha_bytes(data)
    out = dict(applied=applied, any_promoted=any_promoted, dry=dry,
               file=STATE.name, before_sha=before_hash, after_sha=after_hash,
               backup=str(STATE.with_name(STATE.name + ".bak_p31_pre_promotion").name),
               at=datetime.now(KST).isoformat(timespec="seconds"))
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
