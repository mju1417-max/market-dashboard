#!/usr/bin/env python3
"""P74 P1 — fresh_symbol_coverage 실측 (읽기 전용).

글로벌 최신봉 1개가 신선하다는 사실을 "302종목 전부 수집"으로 해석하지 않기 위해
① fetch_log 종목별 최신 봉 시각, ② bar_receipts 종목별 최근 수신 시각을 따로 집계한다.

출력: research/.p74_work/p74_fresh_symbol_coverage.json
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import quote

WS = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
TARGETS = {
    "UP": (WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db", "market", 302),
    "KR": (WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", "symbol", 150),
    "US": (WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", "symbol", 150),
}
OUT = WS / "research/.p74_work/p74_fresh_symbol_coverage.json"

FRESH_S = 900          # 운용 기준(15분) — 봉 마감 후 15분 이내
WINDOW_S = 1800        # 관측 창


def parse(v):
    if isinstance(v, (int, float)):
        return datetime.fromtimestamp(int(v), timezone.utc)
    d = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def main() -> int:
    now = datetime.now(KST)
    out = {}
    for mk, (db, col, declared) in TARGETS.items():
        c = sqlite3.connect("file:" + quote(str(db), safe="/") + "?mode=ro", uri=True, timeout=5)
        c.execute("PRAGMA query_only=ON")
        cols = {r[1] for r in c.execute("PRAGMA table_info(candles_1m)")}
        ts_col = "ts_utc" if "ts_utc" in cols else "bar_ts"
        per_symbol = {}
        for s, mx in c.execute(f"SELECT {col}, MAX({ts_col}) FROM candles_1m GROUP BY {col}"):
            per_symbol[s] = parse(mx)
        receipts = {}
        rcols = {r[1] for r in c.execute("PRAGMA table_info(bar_receipts)")}
        rcol = col if col in rcols else ("symbol" if "symbol" in rcols else "market")
        for s, mx in c.execute(f"SELECT {rcol}, MAX(received_at) FROM bar_receipts GROUP BY {rcol}"):
            receipts[s] = parse(mx)
        flog = {}
        fcols = {r[1] for r in c.execute("PRAGMA table_info(fetch_log)")}
        key = col if col in fcols else "market"
        sel = ", ".join(x for x in ("last_fetched_at", "status", "error_msg") if x in fcols)
        for row in c.execute(f"SELECT {key}, {sel} FROM fetch_log"):
            flog[row[0]] = row
        c.close()

        def ratio(source, limit_s):
            vals = [v for v in source.values()]
            fresh = sum(1 for v in vals if -120 <= (now - v).total_seconds() <= limit_s)
            return fresh, len(vals)

        candles_fresh, candles_n = ratio(per_symbol, FRESH_S)
        candles_win, _ = ratio(per_symbol, WINDOW_S)
        rec_fresh, rec_n = ratio(receipts, FRESH_S)
        rec_win, _ = ratio(receipts, WINDOW_S)
        ages = sorted(((now - v).total_seconds()) for v in per_symbol.values())
        late = [(s, round((now - v).total_seconds())) for s, v in per_symbol.items()
                if (now - v).total_seconds() > WINDOW_S]
        late.sort(key=lambda x: -x[1])
        st = {}
        for rec in flog.values():
            status = rec[2] if len(rec) > 2 else rec[1]
            st[status] = st.get(status, 0) + 1
        # 세션 상대 신선도: 장이 닫힌 시장은 벽시계 기준이 무의미하므로 세션 종료 도달률을 따로 센다.
        session_close = None
        if mk == "KR":
            session_close = datetime(2026, 11, 23, 15, 30, tzinfo=KST)
        elif mk == "US":
            session_close = datetime(2026, 11, 23, 10, 0, tzinfo=timezone.utc)  # 05:00 ET 프리마켓 진행 기준
        session_hit = None
        if session_close is not None:
            session_hit = sum(1 for v in per_symbol.values() if v >= session_close)
        out[mk] = dict(
            db=db.name, declared_symbols=declared,
            candles_symbols_seen=len(per_symbol),
            candle_fresh_le_900s=candles_fresh, candle_fresh_ratio_900=round(candles_fresh / max(1, candles_n), 4),
            candle_fresh_le_1800s=candles_win, candle_fresh_ratio_1800=round(candles_win / max(1, candles_n), 4),
            receipt_symbols_seen=len(receipts),
            receipt_fresh_le_900s=rec_fresh, receipt_fresh_ratio_900=round(rec_fresh / max(1, rec_n), 4),
            receipt_fresh_le_1800s=rec_win, receipt_fresh_ratio_1800=round(rec_win / max(1, rec_n), 4),
            age_p50_s=round(ages[len(ages) // 2], 1) if ages else None,
            age_p90_s=round(ages[int(len(ages) * 0.9)], 1) if ages else None,
            age_max_s=round(ages[-1], 1) if ages else None,
            late_symbols_top=late[:15], late_symbol_count=len(late),
            fetch_log_symbols=len(flog), fetch_log_status=st,
            fetch_log_errors=sum(1 for r in flog.values() if r[-1]),
            fetch_log_error_symbols=[k for k, r in flog.items() if r[-1]][:10],
            fetch_log_last_poll=max((r[1] for r in flog.values() if isinstance(r[1], str)), default=None),
            session_relative=dict(reference=session_close.isoformat() if session_close else None,
                                  reached=session_hit,
                                  ratio=round(session_hit / max(1, len(per_symbol)), 4) if session_hit is not None else None),
            note=("글로벌 최신봉 신선도는 종목별 수집 완료를 뜻하지 않는다. "
                  "fresh_symbol_coverage 는 종목별 최신 봉/영수증 시각 기준 비율이다."),
        )
    doc = dict(generated_at=now.isoformat(timespec="seconds"), thresholds=dict(fresh_s=FRESH_S, window_s=WINDOW_S),
               markets=out, read_only=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: {kk: vv for kk, vv in v.items() if kk.startswith(("candle", "receipt", "age", "fetch", "declared", "late_symbol_count"))}
                      for k, v in out.items()}, ensure_ascii=False, indent=1))
    print("saved", OUT)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
