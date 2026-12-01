#!/usr/bin/env python3
"""research/reconcile_candle_counts_20261120.py — P0-7: '24,480봉' 차이 재현·규명.

보고된 두 수치(2026-11-20)
  19:45 연구 스냅숏  총 10,798,204봉 (UP 1,538,894 · KR 4,688,350 · US 4,570,960)
  19:55 monitor/latest.json 총 10,773,724봉 (UP 1,523,169 · KR 4,678,981 · US 4,571,574)
  차이 24,480봉.

이 스크립트가 하는 일
  ① 각 시장 원본 DB 에서 **정의가 다른 두 수치를 같은 시점에** 나란히 잰다.
       - bars        : SELECT COUNT(*) FROM candles_1m            (실제 저장된 봉, PK 중복 제거)
       - saved       : SELECT SUM(candles_saved) FROM fetch_log   (수집기가 '받아서 저장했다'고 센 누적)
       - rows        : SELECT COUNT(*) FROM fetch_log             (감시 종목 수)
  ② 19:45 스냅숏 파일(three_market_measure_*.json)과 GitHub monitor/latest.json(19:55)의
     값이 어느 정의와 일치하는지 대조한다.
  ③ 시장별 차이의 산술(Δ = bars − saved)과 그 원인(정의 차이·시점 차이)을 기록한다.
  ④ DB 식별자(파일 크기·mtime·페이지 수·헤더 해시)와 사용한 쿼리 문자열을 남긴다(재현용).

결과: research/candle_count_reconcile_20261120.json
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import safe_ro  # noqa: E402

KST = timezone(timedelta(hours=9))
DBS = {
    "UP": WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "KR": WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "US": WS / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}
SYM = {"UP": "market", "KR": "symbol", "US": "symbol"}
Q = {
    "bars": "SELECT COUNT(*) FROM candles_1m",
    "saved": "SELECT COALESCE(SUM(candles_saved),0) FROM fetch_log",
    "rows": "SELECT COUNT(*) FROM fetch_log",
    "sym_bars": "SELECT COUNT(DISTINCT {sym}) FROM candles_1m",
    "span": "SELECT MIN(ts_utc), MAX(ts_utc) FROM candles_1m",
}
PUB_1945 = {"UP": 1538894, "KR": 4688350, "US": 4570960}
PUB_1955 = {"UP": 1523169, "KR": 4678981, "US": 4571574}


def db_ident(p):
    st = p.stat()
    h = hashlib.sha1()
    with open(p, "rb") as fh:
        h.update(fh.read(4096))
    return {"file": p.name, "size": st.st_size, "mtime": int(st.st_mtime),
            "header_sha1_4k": h.hexdigest()[:16], "page_count": st.st_size // 4096}


def measure(mkt, p):
    out = {"market": mkt, "db": db_ident(p) if p.exists() else None, "queries": {}}
    if not p.exists():
        out["error"] = "db_missing"
        return out
    t0 = time.time()
    conn, info = safe_ro.open_ro(p, snap_dir=WS / "tmp" / "reconcile_snap",
                                health_path=WS / "tmp" / "reconcile_health.json", label=mkt)
    try:
        for k, q in Q.items():
            sql = q.replace("{sym}", SYM[mkt])
            out["queries"][k] = sql
            row = conn.execute(sql).fetchone()
            out[k] = [int(x) if isinstance(x, int) else x for x in row]
        d = {}
        for k in ("bars", "saved", "rows", "sym_bars"):
            d[k] = out[k][0]
        if d["saved"]:
            d["delta_bars_minus_saved"] = d["bars"] - d["saved"]
            d["delta_pct"] = round(100.0 * (d["bars"] - d["saved"]) / d["saved"], 4)
        mn, mx = out["span"]
        def _kst(v):
            if v is None:
                return None
            if isinstance(v, str):
                return v[:19]                      # UP 은 ts_utc 가 ISO 문자열이다
            return datetime.fromtimestamp(v, KST).strftime("%Y-%m-%dT%H:%M:%S")
        out["span_kst"] = [_kst(mn), _kst(mx)]
        out.update(d)
    finally:
        conn.close()
    out["open_mode"] = info["mode"]
    out["seconds"] = round(time.time() - t0, 2)
    out["measured_at"] = datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")
    return out


def main():
    res = {"at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
           "published_1945": PUB_1945, "published_1955": PUB_1955,
           "published_total_1945": sum(PUB_1945.values()),
           "published_total_1955": sum(PUB_1955.values()),
           "published_diff": sum(PUB_1945.values()) - sum(PUB_1955.values()), "markets": {}}
    for mkt, p in DBS.items():
        res["markets"][mkt] = measure(mkt, p)
    # 정의 대조: 각 발표값이 어느 정의(bars/saved)와 가까운가
    for mkt, m in res["markets"].items():
        if "bars" not in m:
            continue
        m["vs_1945"] = {"bars_diff": m["bars"] - PUB_1945[mkt],
                        "saved_diff": m["saved"] - PUB_1945[mkt]}
        m["vs_1955"] = {"bars_diff": m["bars"] - PUB_1955[mkt],
                        "saved_diff": m["saved"] - PUB_1955[mkt]}
        # 19:45 는 COUNT(*), 19:55 는 SUM(candles_saved) 계열인지 (시점 차이 감안한 근접도)
        m["definition_match"] = {
            "1945": "bars(COUNT(*))" if abs(m["vs_1945"]["bars_diff"]) < abs(m["vs_1945"]["saved_diff"]) else "saved(SUM)",
            "1955": "bars(COUNT(*))" if abs(m["vs_1955"]["bars_diff"]) < abs(m["vs_1955"]["saved_diff"]) else "saved(SUM)",
        }
    res["now_totals"] = {
        "bars": sum((m.get("bars") or 0) for m in res["markets"].values()),
        "saved": sum((m.get("saved") or 0) for m in res["markets"].values()),
    }
    res["now_diff"] = res["now_totals"]["bars"] - res["now_totals"]["saved"]
    out = WS / "research" / "candle_count_reconcile_20261120.json"
    out.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: res[k] for k in ("at", "published_total_1945", "published_total_1955",
                                          "published_diff", "now_totals", "now_diff")},
                     ensure_ascii=False, indent=1))
    for mkt, m in res["markets"].items():
        print("%s bars=%s saved=%s rows=%s Δ=%s (%s%%) match1945=%s match1955=%s"
              % (mkt, m.get("bars"), m.get("saved"), m.get("rows"),
                 m.get("delta_bars_minus_saved"), m.get("delta_pct"),
                 (m.get("definition_match") or {}).get("1945"),
                 (m.get("definition_match") or {}).get("1955")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
