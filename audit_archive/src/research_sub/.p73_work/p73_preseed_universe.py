#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p73_work/p73_preseed_universe.py — 제73차: KR 150종목 기준본을 state/universe_cache 에 프리시드.

왜 필요한가
  패치 후 캐시 경로는 `state/universe_cache/universe_KR_150_20261120.json` 이다. 첫 rotate 회차에서
  이 파일이 없으면 샌드박스 안에서 정상 빌드(읽기 46만행·12일 집계)를 하게 되고, rotate 예산 11초를
  넘겨 `budget_stop` 으로 끝날 수 있다. 그래서 **당일 컷오프가 유효한 기준본**을 미리 만들어 둔다.

무엇을 쓰나
  · 저장 위치: scheduled-actions/🔬-자가발전-패턴-연구/state/universe_cache/universe_KR_150_20261120.json
  · 내용: 패치된 `RU.load_or_build("KR", 150, path=cache, seed_from=legacy)` 의 **정상 경로 산출물**.
    (선정 규칙·컷오프·가격하한·lookback·정렬은 research_universe 가 그대로 결정한다. 이 스크립트는
     새 규칙을 만들지 않는다.)
  · 실행 시각이 15:30 이후이므로 컷오프(11-23 15:30)는 과거다 — 컷오프 이후 봉은 한 행도 읽지 않는다.

기록: 같은 폴더의 p73_preseed_report.json
  생성 시각, 컷오프, 저장 경로, 파일 SHA-256, 순서반영 SHA-256, 150종목, 상위 60 일치 여부(기존 운영본 대비).
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = dt.timezone(dt.timedelta(hours=9))
sys.path.insert(0, str(WS / "research"))
import research_universe as RU  # noqa: E402

CACHE = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/universe_cache/universe_KR_150_20261120.json"
LEGACY = WS / "research/reports/universe_KR_150_20261120.json"
PROD60 = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/prod_universe_KR.json"
OUT = WS / "research/.p73_work/p73_preseed_report.json"


def order_sha(symbols) -> str:
    return hashlib.sha256("\n".join(symbols).encode()).hexdigest()


def main() -> int:
    t0 = time.monotonic()
    cur = RU.last_complete_cutoff("KR")
    cache = CACHE
    cache.parent.mkdir(parents=True, exist_ok=True)
    existed_before = cache.exists()
    doc = RU.load_or_build("KR", 150, path=cache, seed_from=(LEGACY if LEGACY.exists() else None))
    elapsed = time.monotonic() - t0
    file_sha = hashlib.sha256(cache.read_bytes()).hexdigest()
    syms = list(doc.get("symbols") or [])
    top60 = syms[:60]
    rep = {
        "at_kst": dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "cache_path": str(cache),
        "existed_before": existed_before,
        "build_seconds": round(elapsed, 2),
        "cutoff_epoch": int(doc["cutoff_epoch"]),
        "cutoff_kst": doc.get("cutoff_kst"),
        "last_complete_cutoff_now": {"epoch": int(cur),
                                     "kst": dt.datetime.fromtimestamp(cur, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")},
        "cutoff_is_past": int(doc["cutoff_epoch"]) <= int(time.time()),
        "doc_created_at": doc.get("created_at"),
        "n_picked": len(syms),
        "n_pool": doc.get("n_pool"),
        "excluded": doc.get("excluded"),
        "lookback_days": doc.get("lookback_days"),
        "price_floor": doc.get("price_floor"),
        "universe_hash": doc.get("universe_hash"),
        "file_sha256": file_sha,
        "order_sha256": order_sha(syms),
        "top60_order_sha256": order_sha(top60),
        "symbols": syms,
        "top60": top60,
        "source_db": doc.get("source_id"),
        "db_identity": doc.get("db_identity"),
        "method": doc.get("method"),
    }
    if PROD60.exists():
        old = json.loads(PROD60.read_text(encoding="utf-8")).get("KR") or []
        same = sum(1 for a, b in zip(old, top60) if a == b)
        rep["prod60_compare"] = {
            "path": str(PROD60), "n": len(old),
            "identical_prefix_positions": same,
            "same_set": set(old) == set(top60),
            "replaced": sorted(set(top60) - set(old)),
            "dropped": sorted(set(old) - set(top60)),
        }
    OUT.write_text(json.dumps(rep, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in rep.items() if k not in ("symbols", "top60")},
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
